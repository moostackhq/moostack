package deploy

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
)

type BuildRequest struct {
	Repo   string
	Label  string
	Build  appfile.Build
	Arches []string
}

type BuildCallbacks struct {
	OnArchStart     func(arch string) io.Writer
	OnArchDone      func(arch string)
	OnArchFail      func(arch string)
	OnArchInterrupt func(arch string)
}

type DeployPlan struct {
	ClusterRef        string
	Spec              *appfile.File
	App               model.App
	Updating          bool
	SecretStore       SecretStoreInfo
	ExistingVolumes   []model.VolumeSpec
	VolumeResizeModes map[string]model.ResizeMode
}

func (p *DeployPlan) ResizeMode(backend string) model.ResizeMode {
	if p == nil || len(p.VolumeResizeModes) == 0 {
		return model.ResizeNone
	}
	key := cmp.Or(backend, "local")
	if mode, ok := p.VolumeResizeModes[key]; ok {
		return mode
	}
	return model.ResizeNone
}

type CertificateWarning struct {
	Host   string
	Reason string
}

type DeployOutcome struct {
	ClusterRef          string
	App                 model.AppRef
	Deployed            bool
	Images              []string
	Hosts               []string
	CertificateWarnings []CertificateWarning
}

type RemovePlan struct {
	ClusterRef string
	App        model.AppState
	Pushed     []registry.Pushed
}

var ErrNoSecretStore = errors.New("there is no secret store")

type ConcurrentChangeError struct {
	ClusterRef string
	Message    string
}

func (e *ConcurrentChangeError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("%s changed meanwhile; run again", sanitizeDisplay(e.ClusterRef))
}

type NoSecretStoreError struct {
	AppRef         model.AppRef
	ClusterRef     string
	Override       *SecretStoreTarget
	LocalFileName  string
	ClusterRelPath string
	ClusterTarget  string
}

func (e *NoSecretStoreError) Unwrap() error {
	return ErrNoSecretStore
}

func (e *NoSecretStoreError) Error() string {
	clusterRef := sanitizeDisplay(e.ClusterRef)
	if e.Override != nil {
		raw := sanitizeDisplay(e.Override.Raw)
		if e.Override.Kind == SecretStoreLocal {
			return fmt.Sprintf("%s at %s; create one with mooctl secret init %s", ErrNoSecretStore, raw, raw)
		}
		rel := sanitizeDisplay(e.ClusterRelPath)
		return fmt.Sprintf("%s at cluster %s (%s); create one with mooctl -c %s secret init %s", ErrNoSecretStore, clusterRef, rel, clusterRef, raw)
	}
	return fmt.Sprintf("%s for %s; create one with:\n  mooctl secret init %s\n  or: mooctl -c %s secret init %s", ErrNoSecretStore, sanitizeDisplay(e.AppRef.String()), sanitizeDisplay(e.LocalFileName), clusterRef, sanitizeDisplay(e.ClusterTarget))
}

type MissingSecretError struct {
	Store SecretStoreInfo
	Ref   appfile.SecretRef
}

func (e *MissingSecretError) Error() string {
	planLabel := sanitizeDisplay(e.Store.PlanLabel)
	storeKey := safeDisplayKey(e.Ref.StoreKey)
	refName := sanitizeDisplay(e.Ref.Name)
	if e.Ref.Name != e.Ref.StoreKey {
		return fmt.Sprintf("secret store %s has no secret %s (mapped from %s)", planLabel, storeKey, refName)
	}
	return fmt.Sprintf("secret store %s has no secret %s", planLabel, storeKey)
}

func safeDisplayKey(s string) string {
	if strings.ContainsAny(s, " \t") || hasControlRune(s) {
		return fmt.Sprintf("%q", s)
	}
	return s
}

func hasControlRune(s string) bool {
	for _, r := range s {
		if r < 0x20 || (r >= 0x7f && r <= 0x9f) {
			return true
		}
	}
	return false
}

func sanitizeDisplay(s string) string {
	if !hasControlRune(s) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		if s[i] == 0x1b && i+1 < len(s) && s[i+1] == '[' {
			j := i + 2
			for j < len(s) && s[j] >= 0x20 && s[j] <= 0x3f {
				j++
			}
			if j < len(s) && s[j] >= 0x40 && s[j] <= 0x7e {
				i = j + 1
				continue
			}
		}
		if s[i] == 0xc2 && i+1 < len(s) && s[i+1] == 0x9b {
			j := i + 2
			for j < len(s) && s[j] >= 0x20 && s[j] <= 0x3f {
				j++
			}
			if j < len(s) && s[j] >= 0x40 && s[j] <= 0x7e {
				i = j + 1
				continue
			}
		}
		r, width := utf8.DecodeRuneInString(s[i:])
		if r == '\n' || r == '\r' || r == '\t' {
			b.WriteByte(' ')
		} else if r >= 0x20 && !(r >= 0x7f && r <= 0x9f) {
			b.WriteRune(r)
		}
		i += width
	}
	return b.String()
}
