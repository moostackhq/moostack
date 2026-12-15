package clusterdir

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode"

	"github.com/moostackhq/moostack/internal/model"
)

type templateTokenKind uint8

const (
	templateLiteral templateTokenKind = iota
	templateSecret
)

type templateToken struct {
	kind  templateTokenKind
	value string
}

// Template is a parsed single-pass string template supporting $$ escapes and
// ${secrets.<NAME>} references.
type Template struct {
	tokens  []templateToken
	secrets []string
}

func safeTemplateExpr(expr string) string {
	const maxLen = 200
	if len(expr) > maxLen || strings.ContainsFunc(expr, unicode.IsControl) {
		return fmt.Sprintf("%.200q", expr)
	}
	return expr
}

func validTemplateRefSyntax(expr string) bool {
	if expr == "" {
		return false
	}
	for _, seg := range strings.Split(expr, ".") {
		if seg == "" {
			return false
		}
		for i := 0; i < len(seg); i++ {
			ch := seg[i]
			if !(('a' <= ch && ch <= 'z') || ('A' <= ch && ch <= 'Z') || ('0' <= ch && ch <= '9') || ch == '_' || ch == '-') {
				return false
			}
		}
	}
	return true
}

// ParseTemplate parses raw in one pass, expanding $$ to a literal $ and
// validating every ${secrets.<NAME>} reference against model.CheckEnvName.
func ParseTemplate(raw string) (Template, error) {
	var tokens []templateToken
	var lit strings.Builder
	used := map[string]struct{}{}
	flush := func() {
		if lit.Len() > 0 {
			tokens = append(tokens, templateToken{kind: templateLiteral, value: lit.String()})
			lit.Reset()
		}
	}
	for i := 0; i < len(raw); {
		if raw[i] != '$' {
			lit.WriteByte(raw[i])
			i++
			continue
		}
		if i+1 >= len(raw) {
			lit.WriteByte('$')
			i++
			continue
		}
		switch raw[i+1] {
		case '$':
			lit.WriteByte('$')
			i += 2
		case '{':
			end := strings.IndexByte(raw[i+2:], '}')
			if end < 0 {
				return Template{}, errors.New(`unclosed "${"`)
			}
			expr := raw[i+2 : i+2+end]
			i = i + 2 + end + 1
			if expr == "" {
				return Template{}, errors.New(`empty "${}"`)
			}
			if !validTemplateRefSyntax(expr) {
				return Template{}, fmt.Errorf(`invalid reference "${%s}"`, safeTemplateExpr(expr))
			}
			parts := strings.Split(expr, ".")
			switch parts[0] {
			case "secrets":
				if len(parts) != 2 || model.CheckEnvName(parts[1]) != nil {
					return Template{}, fmt.Errorf(`invalid reference "${%s}"`, safeTemplateExpr(expr))
				}
				used[parts[1]] = struct{}{}
				flush()
				tokens = append(tokens, templateToken{kind: templateSecret, value: parts[1]})
			default:
				return Template{}, fmt.Errorf(`unknown reference "${%s}"`, safeTemplateExpr(expr))
			}
		default:
			lit.WriteByte('$')
			i++
		}
	}
	flush()
	var secrets []string
	if len(used) > 0 {
		secrets = slices.Sorted(maps.Keys(used))
	}
	return Template{tokens: tokens, secrets: secrets}, nil
}

// Secrets returns the sorted, deduplicated secret names referenced by t.
func (t Template) Secrets() []string {
	return slices.Clone(t.secrets)
}

// HasSecrets reports whether t references at least one secret.
func (t Template) HasSecrets() bool {
	return len(t.secrets) > 0
}

// IsSingleSecretRef reports whether t is solely a single ${secrets.<NAME>}
// reference with no surrounding text, returning <NAME> and true when so.
func (t Template) IsSingleSecretRef() (string, bool) {
	if len(t.tokens) == 1 && t.tokens[0].kind == templateSecret {
		return t.tokens[0].value, true
	}
	return "", false
}

// Eval substitutes each ${secrets.<NAME>} reference from secrets in a single
// non-recursive pass.
func (t Template) Eval(secrets map[string]string) (string, error) {
	var b strings.Builder
	for _, tok := range t.tokens {
		switch tok.kind {
		case templateLiteral:
			b.WriteString(tok.value)
		case templateSecret:
			val, ok := secrets[tok.value]
			if !ok {
				return "", fmt.Errorf("missing secret %q", tok.value)
			}
			b.WriteString(val)
		}
	}
	return b.String(), nil
}
