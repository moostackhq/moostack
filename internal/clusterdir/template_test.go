package clusterdir_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
)

func TestParseTemplateValidAndEval(t *testing.T) {
	cases := map[string]struct {
		raw            string
		wantSecrets    []string
		wantSingle     string
		wantSingleOK   bool
		secrets        map[string]string
		wantEval       string
		wantEvalErrSub string
	}{
		"plain literal": {
			raw:      "plain-value",
			wantEval: "plain-value",
		},
		"empty literal": {
			raw:      "",
			wantEval: "",
		},
		"bare dollar": {
			raw:      "cost$5$",
			wantEval: "cost$5$",
		},
		"escaped dollar before braces stays literal": {
			raw:      "$${secrets.HCLOUD_TOKEN}",
			wantEval: "${secrets.HCLOUD_TOKEN}",
		},
		"four dollars before braces stay literal": {
			raw:      "$$$${secrets.HCLOUD_TOKEN}",
			wantEval: "$${secrets.HCLOUD_TOKEN}",
		},
		"escaped dollar before secret ref": {
			raw:         "$$${secrets.HCLOUD_TOKEN}",
			wantSecrets: []string{"HCLOUD_TOKEN"},
			secrets:     map[string]string{"HCLOUD_TOKEN": "tok-1"},
			wantEval:    "$tok-1",
		},
		"single secret reference": {
			raw:          "${secrets.HCLOUD_TOKEN}",
			wantSecrets:  []string{"HCLOUD_TOKEN"},
			wantSingle:   "HCLOUD_TOKEN",
			wantSingleOK: true,
			secrets:      map[string]string{"HCLOUD_TOKEN": "sec-value"},
			wantEval:     "sec-value",
		},
		"underscore leading secret name": {
			raw:          "${secrets._TOKEN_1}",
			wantSecrets:  []string{"_TOKEN_1"},
			wantSingle:   "_TOKEN_1",
			wantSingleOK: true,
			secrets:      map[string]string{"_TOKEN_1": "v1"},
			wantEval:     "v1",
		},
		"multiple and duplicate secret refs sorted deduplicated": {
			raw:         "pre-${secrets.B}-${secrets.A}-${secrets.B}-$$",
			wantSecrets: []string{"A", "B"},
			secrets:     map[string]string{"A": "1", "B": "2"},
			wantEval:    "pre-2-1-2-$",
		},
		"non-recursive secret value containing template syntax": {
			raw:          "${secrets.A}",
			wantSecrets:  []string{"A"},
			wantSingle:   "A",
			wantSingleOK: true,
			secrets:      map[string]string{"A": "${secrets.B}$$", "B": "must-not-expand"},
			wantEval:     "${secrets.B}$$",
		},
		"missing secret fails eval": {
			raw:            "${secrets.MISSING}",
			wantSecrets:    []string{"MISSING"},
			wantSingle:     "MISSING",
			wantSingleOK:   true,
			secrets:        map[string]string{},
			wantEvalErrSub: `missing secret "MISSING"`,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			tpl, err := clusterdir.ParseTemplate(tc.raw)
			if err != nil {
				t.Fatalf("ParseTemplate(%q) unexpected error: %v", tc.raw, err)
			}
			if got := tpl.Secrets(); !slices.Equal(got, tc.wantSecrets) {
				t.Errorf("Secrets() = %v, want %v", got, tc.wantSecrets)
			}
			if got := tpl.HasSecrets(); got != (len(tc.wantSecrets) > 0) {
				t.Errorf("HasSecrets() = %t, want %t", got, len(tc.wantSecrets) > 0)
			}
			if gotKey, gotOK := tpl.IsSingleSecretRef(); gotKey != tc.wantSingle || gotOK != tc.wantSingleOK {
				t.Errorf("IsSingleSecretRef() = (%q, %t), want (%q, %t)", gotKey, gotOK, tc.wantSingle, tc.wantSingleOK)
			}
			got, err := tpl.Eval(tc.secrets)
			if tc.wantEvalErrSub != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantEvalErrSub) {
					t.Errorf("Eval() = (%q, %v), want error containing %q", got, err, tc.wantEvalErrSub)
				}
				return
			}
			if err != nil || got != tc.wantEval {
				t.Errorf("Eval() = (%q, %v), want (%q, nil)", got, err, tc.wantEval)
			}
		})
	}
	t.Run("Secrets returns defensive copy", func(t *testing.T) {
		tpl, err := clusterdir.ParseTemplate("${secrets.A}-${secrets.B}")
		if err != nil {
			t.Fatal(err)
		}
		got := tpl.Secrets()
		got[0] = "MUTATED"
		if again := tpl.Secrets(); !slices.Equal(again, []string{"A", "B"}) {
			t.Fatalf("Secrets() mutated internal slice: %v", again)
		}
	})
}

func TestParseTemplateRefusesMalformedAndUnknownNamespaces(t *testing.T) {
	cases := map[string]struct {
		raw  string
		want string
	}{
		"unclosed":              {"${secrets.FOO", `unclosed "${"`},
		"empty":                 {"${}", `empty "${}"`},
		"unknown namespace":     {"${env.FOO}", `unknown reference`},
		"bare name":             {"${project}", `unknown reference`},
		"proxy namespace":       {"${proxy.web.host}", `unknown reference`},
		"missing secret name":   {"${secrets.}", `invalid reference`},
		"bare secrets":          {"${secrets}", `invalid reference`},
		"extra dot segment":     {"${secrets.A.B}", `invalid reference`},
		"digit leading name":    {"${secrets.1BAD}", `invalid reference`},
		"hyphen in name":        {"${secrets.BAD-NAME}", `invalid reference`},
		"space in expression":   {"${secrets.BAD NAME}", `invalid reference`},
		"nested braces":         {"${secrets.${FOO}}", `invalid reference`},
		"control char in expr":  {"${secrets.\x1b[31m}", `invalid reference`},
		"expr at 200 char cap":  {"${" + strings.Repeat("a", 200) + "}", `unknown reference`},
		"expr over 200 char cap": {"${" + strings.Repeat("a", 201) + "}", `unknown reference`},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := clusterdir.ParseTemplate(tc.raw)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("ParseTemplate(%q) = %v, want error containing %q", tc.raw, err, tc.want)
			}
			if err != nil && strings.Contains(err.Error(), "\x1b") {
				t.Errorf("ParseTemplate(%q) leaked raw escape sequence: %q", tc.raw, err.Error())
			}
		})
	}

	t.Run("over 200 char expr is truncated in error", func(t *testing.T) {
		long200 := "${" + strings.Repeat("a", 200) + "}"
		_, err200 := clusterdir.ParseTemplate(long200)
		if err200 == nil || !strings.Contains(err200.Error(), strings.Repeat("a", 200)) || strings.Contains(err200.Error(), `"`+strings.Repeat("a", 200)+`"`) {
			t.Errorf("200-char expr error = %v, want raw 200-char expr", err200)
		}
		long201 := "${" + strings.Repeat("a", 201) + "}"
		_, err201 := clusterdir.ParseTemplate(long201)
		if err201 == nil || strings.Contains(err201.Error(), strings.Repeat("a", 201)) || !strings.Contains(err201.Error(), strings.Repeat("a", 200)) {
			t.Errorf("201-char expr error = %v, want expr capped at 200 chars", err201)
		}
	})
}

func FuzzParseTemplate(f *testing.F) {
	for _, seed := range []string{
		"",
		"plain",
		"$$",
		"$$$",
		"${secrets.HCLOUD_TOKEN}",
		"$${secrets.HCLOUD_TOKEN}",
		"$$$${secrets.HCLOUD_TOKEN}",
		"${secrets.}",
		"${}",
		"${unclosed",
		"${env.FOO}",
		"${secrets.1A}",
		"${secrets.A.B}",
		"a-${secrets.A}-b-${secrets.B}-$$",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		tpl, err := clusterdir.ParseTemplate(raw)
		if err != nil {
			if strings.ContainsAny(err.Error(), "\x00\x1b") {
				t.Fatalf("error contains raw control bytes: %q", err.Error())
			}
			return
		}
		secrets := tpl.Secrets()
		if tpl.HasSecrets() != (len(secrets) > 0) {
			t.Fatalf("HasSecrets()=%t inconsistent with len(Secrets())=%d", tpl.HasSecrets(), len(secrets))
		}
		for i, k := range secrets {
			if err := model.CheckEnvName(k); err != nil {
				t.Fatalf("Secrets()[%d] = %q fails CheckEnvName: %v", i, k, err)
			}
			if i > 0 && secrets[i-1] >= k {
				t.Fatalf("Secrets() not strictly sorted & deduped: %v", secrets)
			}
		}
		if singleKey, ok := tpl.IsSingleSecretRef(); ok {
			if len(secrets) != 1 || secrets[0] != singleKey {
				t.Fatalf("IsSingleSecretRef=(%q, true) inconsistent with Secrets=%v", singleKey, secrets)
			}
			if raw != "${secrets."+singleKey+"}" {
				t.Fatalf("IsSingleSecretRef true for %q", raw)
			}
		}
		secMap := make(map[string]string, len(secrets))
		for _, k := range secrets {
			secMap[k] = "${secrets.OTHER}$$"
		}
		got, err := tpl.Eval(secMap)
		if err != nil {
			t.Fatalf("Eval with all declared secrets failed: %v", err)
		}
		if len(secrets) > 0 {
			if !strings.Contains(got, "${secrets.OTHER}$$") {
				t.Fatalf("Eval did not preserve secret value non-recursively: %q", got)
			}
			missingMap := make(map[string]string, len(secrets)-1)
			const sentinel = "SUPER_SECRET_SENTINEL_VALUE"
			for _, k := range secrets[1:] {
				missingMap[k] = sentinel
			}
			if _, merr := tpl.Eval(missingMap); merr == nil {
				t.Fatalf("Eval succeeded with missing secret %q", secrets[0])
			} else if strings.Contains(merr.Error(), sentinel) {
				t.Fatalf("Eval error leaked another secret's value: %v", merr)
			}
		} else if !strings.Contains(raw, "$") && got != raw {
			t.Fatalf("Eval(%q) = %q, want literal identity", raw, got)
		}
		escaped := strings.ReplaceAll(raw, "$", "$$")
		litTpl, err := clusterdir.ParseTemplate(escaped)
		if err != nil {
			t.Fatalf("ParseTemplate(escaped %q) failed: %v", escaped, err)
		}
		if litTpl.HasSecrets() {
			t.Fatalf("escaped %q still has secrets %v", escaped, litTpl.Secrets())
		}
		if litOut, err := litTpl.Eval(nil); err != nil || litOut != raw {
			t.Fatalf("escaped round-trip Eval = (%q, %v), want (%q, nil)", litOut, err, raw)
		}
	})
}
