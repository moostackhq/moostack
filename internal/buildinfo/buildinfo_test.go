package buildinfo_test

import (
	"encoding/json"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/moostackhq/moostack/internal/buildinfo"
)

func TestResolveBuildMetadata(t *testing.T) {
	t.Parallel()

	const fullCommit = "abc1234567890abcdef1234567890abcdef12345"
	const otherCommit = "9999999999999999999999999999999999999999"
	const commitTime = "2026-12-16T10:00:00Z"

	makeBI := func(mainVer, rev, tm, modified, goVer string) *debug.BuildInfo {
		var settings []debug.BuildSetting
		if rev != "" {
			settings = append(settings, debug.BuildSetting{Key: "vcs.revision", Value: rev})
		}
		if tm != "" {
			settings = append(settings, debug.BuildSetting{Key: "vcs.time", Value: tm})
		}
		if modified != "" {
			settings = append(settings, debug.BuildSetting{Key: "vcs.modified", Value: modified})
		}
		return &debug.BuildInfo{
			GoVersion: goVer,
			Main:      debug.Module{Version: mainVer},
			Settings:  settings,
		}
	}

	cases := []struct {
		name              string
		in                buildinfo.Input
		want              buildinfo.Info
		wantReleaseCommit string
		wantLine          string
		wantShort         string
	}{
		{
			name: "tagged_release",
			in: buildinfo.Input{
				Version:      "v0.1.0",
				Commit:       fullCommit,
				Channel:      "release",
				ReleaseBuild: true,
				BuildInfo:    makeBI("v0.1.0", fullCommit, commitTime, "false", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "v0.1.0",
				Channel:    "release",
				Commit:     fullCommit,
				CommitTime: commitTime,
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    true,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl v0.1.0 (abc1234)",
			wantShort:         "v0.1.0",
		},
		{
			name: "ci_edge",
			in: buildinfo.Input{
				Version:      "edge",
				Commit:       fullCommit,
				Channel:      "edge",
				ReleaseBuild: true,
				BuildInfo:    makeBI("(devel)", fullCommit, commitTime, "false", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "edge",
				Channel:    "edge",
				Commit:     fullCommit,
				CommitTime: commitTime,
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    true,
			},
			wantReleaseCommit: fullCommit,
			wantLine:          "mooctl edge (abc1234)",
			wantShort:         "edge-abc1234",
		},
		{
			name: "ci_edge_different_vcs_commit_does_not_leak_dirty_or_mismatched_time",
			in: buildinfo.Input{
				Version:      "edge",
				Commit:       fullCommit,
				Channel:      "edge",
				ReleaseBuild: true,
				BuildInfo:    makeBI("(devel)", otherCommit, commitTime, "true", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "edge",
				Channel:    "edge",
				Commit:     fullCommit,
				CommitTime: "",
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    true,
			},
			wantReleaseCommit: fullCommit,
			wantLine:          "mooctl edge (abc1234)",
			wantShort:         "edge-abc1234",
		},
		{
			name: "local_dev_clean",
			in: buildinfo.Input{
				ReleaseBuild: false,
				BuildInfo:    makeBI("(devel)", fullCommit, commitTime, "false", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "darwin",
				GOARCH:       "arm64",
			},
			want: buildinfo.Info{
				Version:    "dev",
				Channel:    "dev",
				Commit:     fullCommit,
				CommitTime: commitTime,
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "darwin/arm64",
				Release:    false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl dev (abc1234)",
			wantShort:         "dev",
		},
		{
			name: "local_dev_clean_go124_untagged_pseudoversion",
			in: buildinfo.Input{
				ReleaseBuild: false,
				BuildInfo:    makeBI("v0.0.0-20261216100000-abc123456789", fullCommit, commitTime, "false", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "dev",
				Channel:    "dev",
				Commit:     fullCommit,
				CommitTime: commitTime,
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl dev (abc1234)",
			wantShort:         "dev",
		},
		{
			name: "local_dev_dirty_go124_untagged_pseudoversion",
			in: buildinfo.Input{
				ReleaseBuild: false,
				BuildInfo:    makeBI("v0.0.0-20261216100000-abc123456789+dirty", fullCommit, commitTime, "true", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "dev",
				Channel:    "dev",
				Commit:     fullCommit,
				CommitTime: commitTime,
				Dirty:      true,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl dev (abc1234, dirty)",
			wantShort:         "dev+dirty",
		},
		{
			name: "local_dev_post_tag_pseudoversion",
			in: buildinfo.Input{
				ReleaseBuild: false,
				BuildInfo:    makeBI("v0.1.1-0.20261216100000-abc123456789+dirty", fullCommit, commitTime, "true", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "dev",
				Channel:    "dev",
				Commit:     fullCommit,
				CommitTime: commitTime,
				Dirty:      true,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl dev (abc1234, dirty)",
			wantShort:         "dev+dirty",
		},
		{
			name: "local_dev_prerelease_pseudoversion",
			in: buildinfo.Input{
				ReleaseBuild: false,
				BuildInfo:    makeBI("v0.1.1-rc.1.0.20261216100000-abc123456789", fullCommit, commitTime, "false", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "dev",
				Channel:    "dev",
				Commit:     fullCommit,
				CommitTime: commitTime,
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl dev (abc1234)",
			wantShort:         "dev",
		},
		{
			name: "local_dev_dirty",
			in: buildinfo.Input{
				ReleaseBuild: false,
				BuildInfo:    makeBI("(devel)", fullCommit, commitTime, "true", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "dev",
				Channel:    "dev",
				Commit:     fullCommit,
				CommitTime: commitTime,
				Dirty:      true,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl dev (abc1234, dirty)",
			wantShort:         "dev+dirty",
		},
		{
			name: "local_dev_vcs_absent",
			in: buildinfo.Input{
				ReleaseBuild: false,
				BuildInfo:    makeBI("(devel)", "", "", "", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "dev",
				Channel:    "dev",
				Commit:     "",
				CommitTime: "",
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl dev",
			wantShort:         "dev",
		},
		{
			name: "local_dev_nil_buildinfo",
			in: buildinfo.Input{
				ReleaseBuild: false,
				BuildInfo:    nil,
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "arm64",
			},
			want: buildinfo.Info{
				Version:    "dev",
				Channel:    "dev",
				Commit:     "",
				CommitTime: "",
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "linux/arm64",
				Release:    false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl dev",
			wantShort:         "dev",
		},
		{
			name: "readbuildinfo_main_version_fallback_clean",
			in: buildinfo.Input{
				ReleaseBuild: false,
				BuildInfo:    makeBI("v0.1.0", "", "", "", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "v0.1.0",
				Channel:    "dev",
				Commit:     "",
				CommitTime: "",
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl v0.1.0",
			wantShort:         "v0.1.0",
		},
		{
			name: "readbuildinfo_main_version_prerelease_tag_preserved",
			in: buildinfo.Input{
				ReleaseBuild: false,
				BuildInfo:    makeBI("v0.1.0-rc.1", "", "", "", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "v0.1.0-rc.1",
				Channel:    "dev",
				Commit:     "",
				CommitTime: "",
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl v0.1.0-rc.1",
			wantShort:         "v0.1.0-rc.1",
		},
		{
			name: "readbuildinfo_main_version_dirty_suffix_without_vcs_modified",
			in: buildinfo.Input{
				ReleaseBuild: false,
				BuildInfo:    makeBI("v0.1.0+dirty", fullCommit, commitTime, "", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "v0.1.0",
				Channel:    "dev",
				Commit:     fullCommit,
				CommitTime: commitTime,
				Dirty:      true,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl v0.1.0 (abc1234, dirty)",
			wantShort:         "v0.1.0+dirty",
		},
		{
			name: "dirty_without_commit",
			in: buildinfo.Input{
				ReleaseBuild: false,
				BuildInfo:    makeBI("(devel)+dirty", "", "", "true", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "dev",
				Channel:    "dev",
				Commit:     "",
				CommitTime: "",
				Dirty:      true,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl dev (dirty)",
			wantShort:         "dev+dirty",
		},
		{
			name: "non_release_ignores_edge_channel_for_release_commit",
			in: buildinfo.Input{
				Version:      "edge",
				Commit:       fullCommit,
				Channel:      "edge",
				ReleaseBuild: false,
				BuildInfo:    makeBI("(devel)", fullCommit, commitTime, "false", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "edge",
				Channel:    "dev",
				Commit:     fullCommit,
				CommitTime: commitTime,
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl edge (abc1234)",
			wantShort:         "edge-abc1234",
		},
		{
			name: "release_build_without_ldflags_defaults_to_dev_channel",
			in: buildinfo.Input{
				ReleaseBuild: true,
				BuildInfo:    makeBI("(devel)", fullCommit, commitTime, "false", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "dev",
				Channel:    "dev",
				Commit:     fullCommit,
				CommitTime: commitTime,
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    true,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl dev (abc1234)",
			wantShort:         "dev",
		},
		{
			name: "release_build_with_version_dev_stays_dev_channel",
			in: buildinfo.Input{
				Version:      "dev",
				Commit:       fullCommit,
				Channel:      "",
				ReleaseBuild: true,
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:   "dev",
				Channel:   "dev",
				Commit:    fullCommit,
				GoVersion: "go1.27.0",
				Platform:  "linux/amd64",
				Release:   true,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl dev (abc1234)",
			wantShort:         "dev",
		},
		{
			name: "release_build_channel_release_without_version_falls_back_to_dev",
			in: buildinfo.Input{
				Version:      "",
				Commit:       fullCommit,
				Channel:      "release",
				ReleaseBuild: true,
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:   "dev",
				Channel:   "dev",
				Commit:    fullCommit,
				GoVersion: "go1.27.0",
				Platform:  "linux/amd64",
				Release:   true,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl dev (abc1234)",
			wantShort:         "dev",
		},
		{
			name: "release_build_infers_edge_channel_from_version",
			in: buildinfo.Input{
				Version:      "edge",
				Commit:       fullCommit,
				Channel:      "",
				ReleaseBuild: true,
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:   "edge",
				Channel:   "edge",
				Commit:    fullCommit,
				GoVersion: "go1.27.0",
				Platform:  "linux/amd64",
				Release:   true,
			},
			wantReleaseCommit: fullCommit,
			wantLine:          "mooctl edge (abc1234)",
			wantShort:         "edge-abc1234",
		},
		{
			name: "release_build_infers_release_channel_from_semver_version",
			in: buildinfo.Input{
				Version:      "v0.1.0",
				Commit:       fullCommit,
				Channel:      "",
				ReleaseBuild: true,
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:   "v0.1.0",
				Channel:   "release",
				Commit:    fullCommit,
				GoVersion: "go1.27.0",
				Platform:  "linux/amd64",
				Release:   true,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl v0.1.0 (abc1234)",
			wantShort:         "v0.1.0",
		},
		{
			name: "release_build_channel_edge_without_version_sets_edge_version",
			in: buildinfo.Input{
				Version:      "",
				Commit:       "",
				Channel:      "edge",
				ReleaseBuild: true,
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:   "edge",
				Channel:   "edge",
				Commit:    "",
				GoVersion: "go1.27.0",
				Platform:  "linux/amd64",
				Release:   true,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl edge",
			wantShort:         "edge",
		},
		{
			name: "ldVersion_with_dirty_suffix_does_not_double_dirty",
			in: buildinfo.Input{
				Version:      "v0.1.0+dirty",
				Commit:       fullCommit,
				Channel:      "release",
				ReleaseBuild: true,
				BuildInfo:    makeBI("v0.1.0+dirty", fullCommit, commitTime, "true", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "v0.1.0",
				Channel:    "release",
				Commit:     fullCommit,
				CommitTime: commitTime,
				Dirty:      true,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    true,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl v0.1.0 (abc1234, dirty)",
			wantShort:         "v0.1.0+dirty",
		},
		{
			name: "short_commit_does_not_panic",
			in: buildinfo.Input{
				Version:      "edge",
				Commit:       "abc",
				Channel:      "edge",
				ReleaseBuild: true,
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:   "edge",
				Channel:   "edge",
				Commit:    "abc",
				GoVersion: "go1.27.0",
				Platform:  "linux/amd64",
				Release:   true,
			},
			wantReleaseCommit: "abc",
			wantLine:          "mooctl edge (abc)",
			wantShort:         "edge-abc",
		},
		{
			name: "exact_7_char_commit_boundary",
			in: buildinfo.Input{
				Version:      "edge",
				Commit:       "1234567",
				Channel:      "edge",
				ReleaseBuild: true,
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:   "edge",
				Channel:   "edge",
				Commit:    "1234567",
				GoVersion: "go1.27.0",
				Platform:  "linux/amd64",
				Release:   true,
			},
			wantReleaseCommit: "1234567",
			wantLine:          "mooctl edge (1234567)",
			wantShort:         "edge-1234567",
		},
		{
			name: "exact_8_char_commit_truncates_to_7",
			in: buildinfo.Input{
				Version:      "edge",
				Commit:       "12345678",
				Channel:      "edge",
				ReleaseBuild: true,
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:   "edge",
				Channel:   "edge",
				Commit:    "12345678",
				GoVersion: "go1.27.0",
				Platform:  "linux/amd64",
				Release:   true,
			},
			wantReleaseCommit: "12345678",
			wantLine:          "mooctl edge (1234567)",
			wantShort:         "edge-1234567",
		},
		{
			name: "unknown_channel_falls_back_to_dev",
			in: buildinfo.Input{
				Version:      "v0.2.0",
				Commit:       fullCommit,
				Channel:      "nightly",
				ReleaseBuild: true,
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:   "v0.2.0",
				Channel:   "dev",
				Commit:    fullCommit,
				GoVersion: "go1.27.0",
				Platform:  "linux/amd64",
				Release:   true,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl v0.2.0 (abc1234)",
			wantShort:         "v0.2.0",
		},
		{
			name: "dirty_edge_refuses_release_commit",
			in: buildinfo.Input{
				Version:      "edge",
				Commit:       fullCommit,
				Channel:      "edge",
				ReleaseBuild: true,
				BuildInfo:    makeBI("(devel)", fullCommit, commitTime, "true", "go1.27.0"),
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "amd64",
			},
			want: buildinfo.Info{
				Version:    "edge",
				Channel:    "edge",
				Commit:     fullCommit,
				CommitTime: commitTime,
				Dirty:      true,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    true,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl edge (abc1234, dirty)",
			wantShort:         "edge-abc1234+dirty",
		},
		{
			name: "platform_falls_back_to_buildinfo_settings",
			in: buildinfo.Input{
				ReleaseBuild: false,
				BuildInfo: &debug.BuildInfo{
					GoVersion: "",
					Settings: []debug.BuildSetting{
						{Key: "GOOS", Value: "darwin"},
						{Key: "GOARCH", Value: "amd64"},
					},
				},
				GoVersion: "go1.27.0",
			},
			want: buildinfo.Info{
				Version:   "dev",
				Channel:   "dev",
				GoVersion: "go1.27.0",
				Platform:  "darwin/amd64",
				Release:   false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl dev",
			wantShort:         "dev",
		},
		{
			name: "partial_platform_and_whitespace_ldflags_left_empty",
			in: buildinfo.Input{
				Version:      "   ",
				Commit:       "  ",
				Channel:      "  ",
				ReleaseBuild: false,
				GoVersion:    "go1.27.0",
				GOOS:         "linux",
				GOARCH:       "",
			},
			want: buildinfo.Info{
				Version:   "dev",
				Channel:   "dev",
				GoVersion: "go1.27.0",
				Platform:  "",
				Release:   false,
			},
			wantReleaseCommit: "",
			wantLine:          "mooctl dev",
			wantShort:         "dev",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := buildinfo.Resolve(tc.in)
			if got != tc.want {
				t.Errorf("Resolve() = %+v, want %+v", got, tc.want)
			}
			if rc := got.ReleaseCommit(); rc != tc.wantReleaseCommit {
				t.Errorf("ReleaseCommit() = %q, want %q", rc, tc.wantReleaseCommit)
			}
			if line := got.Line("mooctl"); line != tc.wantLine {
				t.Errorf("Line(mooctl) = %q, want %q", line, tc.wantLine)
			}
			if short := got.Short(); short != tc.wantShort {
				t.Errorf("Short() = %q, want %q", short, tc.wantShort)
			}
		})
	}
}

func TestZeroInfoAndEmptyNameFormatting(t *testing.T) {
	t.Parallel()
	var zero buildinfo.Info
	if got := zero.Line("mooctl"); got != "mooctl dev" {
		t.Errorf("zero.Line(mooctl) = %q, want %q", got, "mooctl dev")
	}
	if got := zero.Line(""); got != "dev" {
		t.Errorf("zero.Line(\"\") = %q, want %q", got, "dev")
	}
	if got := zero.Short(); got != "dev" {
		t.Errorf("zero.Short() = %q, want %q", got, "dev")
	}
	info := buildinfo.Info{Version: "v0.1.0", Commit: "abc1234567"}
	if got := info.Line(""); got != "v0.1.0 (abc1234)" {
		t.Errorf("info.Line(\"\") = %q, want %q", got, "v0.1.0 (abc1234)")
	}
	nonReleaseEdge := buildinfo.Info{Version: "edge", Channel: buildinfo.ChannelEdge, Commit: "abc1234567890abcdef1234567890abcdef12345", Release: false}
	if rc := nonReleaseEdge.ReleaseCommit(); rc != "" {
		t.Errorf("nonReleaseEdge.ReleaseCommit() = %q, want empty", rc)
	}
}

func TestInfoJSONHasExactContractKeys(t *testing.T) {
	t.Parallel()
	info := buildinfo.Info{
		Version:    "v0.1.0",
		Channel:    "release",
		Commit:     "abc1234567890abcdef1234567890abcdef12345",
		CommitTime: "2026-12-16T10:00:00Z",
		Dirty:      false,
		GoVersion:  "go1.27.0",
		Platform:   "linux/amd64",
		Release:    true,
	}
	raw, err := json.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	wantKeys := []string{"version", "channel", "commit", "commit_time", "dirty", "go_version", "platform"}
	if len(m) != len(wantKeys) {
		t.Fatalf("JSON keys = %v, want %v", m, wantKeys)
	}
	for _, k := range wantKeys {
		if _, ok := m[k]; !ok {
			t.Errorf("missing JSON key %q in %s", k, raw)
		}
	}
}

func TestCurrentReflectsRuntime(t *testing.T) {
	t.Parallel()
	info := buildinfo.Current()
	if info.Platform != runtime.GOOS+"/"+runtime.GOARCH {
		t.Errorf("Platform = %q, want %q", info.Platform, runtime.GOOS+"/"+runtime.GOARCH)
	}
	if info.GoVersion == "" {
		t.Error("GoVersion is empty")
	}
	if info.Release != buildinfo.IsReleaseBuild() {
		t.Errorf("Release = %v, want IsReleaseBuild() = %v", info.Release, buildinfo.IsReleaseBuild())
	}
	if !buildinfo.IsReleaseBuild() && info.ReleaseCommit() != "" {
		t.Errorf("non-release build returned non-empty ReleaseCommit %q", info.ReleaseCommit())
	}
}
