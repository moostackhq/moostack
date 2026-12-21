package model_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/model"
)

func TestGitSourceSpecValidate(t *testing.T) {
	t.Parallel()

	valid := []model.GitSourceSpec{
		{URL: "https://github.com/org/repo.git", Mode: model.GitBuildAppFile},
		{URL: "https://github.com/org/repo", Ref: "main", Subpath: "services/api", Mode: model.GitBuildFile, BuildFile: "Containerfile.prod"},
		{URL: "http://git.internal:3000/org/app.git", Ref: "v1.2.3", Mode: model.GitBuildRailpack},
		{URL: "git@github.com:org/private-repo.git", Ref: "0123456789abcdef0123456789abcdef01234567", Mode: model.GitBuildAppFile, Environment: "prod", AuthKind: model.GitAuthSSH, AuthSecretKey: model.GitCredentialSecretKey},
		{URL: "ssh://git@gitlab.example.com:2222/team/app.git", Mode: model.GitBuildRailpack, AuthKind: model.GitAuthSSH, AuthSecretKey: model.GitCredentialSecretKey},
		{URL: "https://gitlab.example.com/team/app.git", Mode: model.GitBuildFile, AuthKind: model.GitAuthToken, AuthUsername: "oauth2", AuthSecretKey: model.GitCredentialSecretKey},
	}
	for i, tc := range valid {
		if err := tc.Validate(); err != nil {
			t.Errorf("valid[%d] (%+v) rejected: %v", i, tc, err)
		}
	}

	invalid := []struct {
		name string
		spec model.GitSourceSpec
	}{
		{"empty url", model.GitSourceSpec{Mode: model.GitBuildAppFile}},
		{"file scheme", model.GitSourceSpec{URL: "file:///etc/passwd", Mode: model.GitBuildAppFile}},
		{"ext scheme", model.GitSourceSpec{URL: "ext::sh -c id", Mode: model.GitBuildAppFile}},
		{"option injection url", model.GitSourceSpec{URL: "--upload-pack=sh", Mode: model.GitBuildAppFile}},
		{"embedded credentials in url", model.GitSourceSpec{URL: "https://user:secret@github.com/org/repo.git", Mode: model.GitBuildAppFile}},
		{"newline in url", model.GitSourceSpec{URL: "https://github.com/org/repo\n.git", Mode: model.GitBuildAppFile}},
		{"option injection ref", model.GitSourceSpec{URL: "https://github.com/org/repo.git", Ref: "--branch=main", Mode: model.GitBuildAppFile}},
		{"space in ref", model.GitSourceSpec{URL: "https://github.com/org/repo.git", Ref: "main;id", Mode: model.GitBuildAppFile}},
		{"dotdot ref", model.GitSourceSpec{URL: "https://github.com/org/repo.git", Ref: "a..b", Mode: model.GitBuildAppFile}},
		{"abs subpath", model.GitSourceSpec{URL: "https://github.com/org/repo.git", Subpath: "/etc", Mode: model.GitBuildFile}},
		{"traversal subpath", model.GitSourceSpec{URL: "https://github.com/org/repo.git", Subpath: "../secret", Mode: model.GitBuildFile}},
		{"traversal build file", model.GitSourceSpec{URL: "https://github.com/org/repo.git", Mode: model.GitBuildFile, BuildFile: "../../Dockerfile"}},
		{"abs build file", model.GitSourceSpec{URL: "https://github.com/org/repo.git", Mode: model.GitBuildFile, BuildFile: "/Dockerfile"}},
		{"invalid mode", model.GitSourceSpec{URL: "https://github.com/org/repo.git", Mode: "kaniko"}},
		{"invalid auth kind", model.GitSourceSpec{URL: "https://github.com/org/repo.git", Mode: model.GitBuildAppFile, AuthKind: "basic"}},
		{"ssh url with token auth", model.GitSourceSpec{URL: "git@github.com:org/repo.git", Mode: model.GitBuildAppFile, AuthKind: model.GitAuthToken}},
		{"https url with ssh auth", model.GitSourceSpec{URL: "https://github.com/org/repo.git", Mode: model.GitBuildAppFile, AuthKind: model.GitAuthSSH}},
		{"invalid env name", model.GitSourceSpec{URL: "https://github.com/org/repo.git", Mode: model.GitBuildAppFile, Environment: "../prod"}},
		{"newline in auth username", model.GitSourceSpec{URL: "https://github.com/org/repo.git", Mode: model.GitBuildAppFile, AuthKind: model.GitAuthToken, AuthUsername: "u\nser"}},
	}
	for _, tc := range invalid {
		if err := tc.spec.Validate(); err == nil {
			t.Errorf("invalid[%s] (%+v) unexpectedly accepted", tc.name, tc.spec)
		}
	}
}

func TestGitCredentialsRedactionAndValidation(t *testing.T) {
	t.Parallel()

	tokCreds := model.GitCredentials{
		Kind:     model.GitAuthToken,
		Username: "x-access-token",
		Token:    "ghp_super_secret_token_value",
	}
	if err := tokCreds.Validate(); err != nil {
		t.Fatalf("token creds Validate: %v", err)
	}
	for _, rendered := range []string{tokCreds.String(), fmt.Sprintf("%#v", tokCreds), tokCreds.LogValue().String()} {
		if strings.Contains(rendered, tokCreds.Token) {
			t.Errorf("token leaked in %q", rendered)
		}
	}

	sshCreds := model.GitCredentials{
		Kind:   model.GitAuthSSH,
		SSHKey: "-----BEGIN OPENSSH PRIVATE KEY-----\nSUPERSECRETKEYDATA\n-----END OPENSSH PRIVATE KEY-----\n",
	}
	if err := sshCreds.Validate(); err != nil {
		t.Fatalf("ssh creds Validate: %v", err)
	}
	for _, rendered := range []string{sshCreds.String(), fmt.Sprintf("%#v", sshCreds), sshCreds.LogValue().String()} {
		if strings.Contains(rendered, "SUPERSECRETKEYDATA") {
			t.Errorf("ssh key leaked in %q", rendered)
		}
	}

	if err := (model.GitCredentials{Kind: model.GitAuthToken}).Validate(); err == nil {
		t.Error("expected empty token to fail validation")
	}
	if err := (model.GitCredentials{Kind: model.GitAuthSSH, SSHKey: "not-a-key"}).Validate(); err == nil {
		t.Error("expected malformed ssh key to fail validation")
	}
}

func TestAppSpecNormalizeClonesGitSource(t *testing.T) {
	t.Parallel()

	useCache := true
	in := model.AppSpec{
		Project:     "acme",
		Environment: "prod",
		Name:        "shop",
		Git: &model.GitSourceSpec{
			URL:      "https://github.com/acme/shop.git",
			Ref:      "main",
			Mode:     model.GitBuildRailpack,
			UseCache: &useCache,
		},
	}
	norm := in.Normalize()
	if norm.Git == nil || norm.Git == in.Git {
		t.Fatalf("expected cloned Git pointer, got %p vs %p", norm.Git, in.Git)
	}
	useCache = false
	if norm.Git.UseCache == nil || !*norm.Git.UseCache {
		t.Fatal("mutating original UseCache mutated normalized copy")
	}
}

func TestGitSourceSpecRejectsCSVAndDashSSH(t *testing.T) {
	t.Parallel()

	badCases := []model.GitSourceSpec{
		{URL: "https://github.com/acme/app.git", Mode: model.GitBuildFile, Subpath: "a,b"},
		{URL: "https://github.com/acme/app.git", Mode: model.GitBuildFile, BuildFile: "Dockerfile,opt=evil"},
		{URL: "ssh://-oProxyCommand=evil@host/repo.git", Mode: model.GitBuildFile, AuthKind: model.GitAuthSSH},
		{URL: "ssh://git@-evil/repo.git", Mode: model.GitBuildFile, AuthKind: model.GitAuthSSH},
	}
	for _, tc := range badCases {
		if err := tc.Validate(); err == nil {
			t.Errorf("expected Validate() error for %+v", tc)
		}
	}
}

func FuzzGitSourceSpecValidate(f *testing.F) {
	f.Add("https://github.com/acme/app.git", "main", "apps/web", "Dockerfile", "x-access-token")
	f.Add("ssh://git@github.com/acme/app.git", "v1.0.0", ".", "", "")
	f.Add("file:///etc/passwd", "--upload-pack=sh", "../etc", "a,b", "-u")
	f.Fuzz(func(t *testing.T, rawURL, ref, subpath, bfile, user string) {
		spec := model.GitSourceSpec{
			URL:          rawURL,
			Ref:          ref,
			Subpath:      subpath,
			BuildFile:    bfile,
			Mode:         model.GitBuildFile,
			AuthUsername: user,
		}
		_ = spec.Validate()
	})
}
