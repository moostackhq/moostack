package builder

import (
	"strings"

	"github.com/moostackhq/moostack/internal/model"
)

const (
	DefaultBuildkitImage    = "moby/buildkit:v0.35.2-rootless"
	DefaultGitImage         = "alpine/git:v2.49.1"
	DefaultPrepImage        = "alpine:3.21"
	DefaultRailpackVersion  = "v0.46.1"
	DefaultRailpackFrontend = "ghcr.io/railwayapp/railpack-frontend:" + DefaultRailpackVersion
)

// NormalizeGitBuildMode maps user-supplied mode strings ("appfile", "dockerfile",
// "file", "railpack") to the canonical model.GitBuildMode.
func NormalizeGitBuildMode(raw string) model.GitBuildMode {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "appfile":
		return model.GitBuildAppFile
	case "dockerfile", "file":
		return model.GitBuildFile
	case "railpack":
		return model.GitBuildRailpack
	default:
		return model.GitBuildMode(strings.TrimSpace(raw))
	}
}

// RailpackSHA256ForArch returns the pinned SHA-256 checksum for the official
// Railpack release archive on a given Go/Linux architecture, or empty if unknown.
func RailpackSHA256ForArch(arch string) string {
	switch arch {
	case "amd64":
		return "3430e5a918f53b8a55aa3a9ee7f8265c1438947ecc587bc7491397cf1d372a60"
	case "arm64":
		return "caec7d54b001862d87df480fe6b1d27991bc91910c16dfbc4cb4e65179d355ba"
	default:
		return ""
	}
}

// ResourceLimits holds build resource limits derived from target node RAM.
type ResourceLimits struct {
	MemoryLimitMiB int
	GoMemLimit     string
	MaxParallelism int
	MaxConcurrency int
}

// LimitsForNodeRAM returns safe in-cluster build limits for a cluster whose
// smallest builder node has memoryMiB MiB of RAM.
func LimitsForNodeRAM(memoryMiB int) ResourceLimits {
	switch {
	case memoryMiB <= 0 || memoryMiB <= 2560:
		return ResourceLimits{
			MemoryLimitMiB: 768,
			GoMemLimit:     "256MiB",
			MaxParallelism: 1,
			MaxConcurrency: 1,
		}
	case memoryMiB <= 4608:
		return ResourceLimits{
			MemoryLimitMiB: 1536,
			GoMemLimit:     "512MiB",
			MaxParallelism: 2,
			MaxConcurrency: 1,
		}
	default:
		return ResourceLimits{
			MemoryLimitMiB: 2048,
			GoMemLimit:     "512MiB",
			MaxParallelism: 2,
			MaxConcurrency: 2,
		}
	}
}
