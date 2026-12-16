package buildinfo

import (
	"cmp"
	"regexp"
	"runtime"
	"runtime/debug"
	"strings"
)

const (
	ChannelRelease = "release"
	ChannelEdge    = "edge"
	ChannelDev     = "dev"
)

const (
	versionDev  = "dev"
	versionEdge = "edge"
)

var (
	version string
	commit  string
	channel string
)

var pseudoVersionPattern = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+\.0\.|-0\.|-)[0-9]{14}-[0-9a-f]{12}$`)

type Input struct {
	Version      string
	Commit       string
	Channel      string
	ReleaseBuild bool
	BuildInfo    *debug.BuildInfo
	GoVersion    string
	GOOS         string
	GOARCH       string
}

type Info struct {
	Version    string `json:"version"`
	Channel    string `json:"channel"`
	Commit     string `json:"commit"`
	CommitTime string `json:"commit_time"`
	Dirty      bool   `json:"dirty"`
	GoVersion  string `json:"go_version"`
	Platform   string `json:"platform"`
	Release    bool   `json:"-"`
}

func IsReleaseBuild() bool {
	return releaseBuild
}

func Current() Info {
	bi, _ := debug.ReadBuildInfo()
	return Resolve(Input{
		Version:      version,
		Commit:       commit,
		Channel:      channel,
		ReleaseBuild: releaseBuild,
		BuildInfo:    bi,
		GoVersion:    runtime.Version(),
		GOOS:         runtime.GOOS,
		GOARCH:       runtime.GOARCH,
	})
}

func Resolve(in Input) Info {
	ldVersion, ldDirty := strings.CutSuffix(strings.TrimSpace(in.Version), "+dirty")
	ldCommit := strings.TrimSpace(in.Commit)
	ldChannel := strings.TrimSpace(in.Channel)

	var mainVer, vcsRevision, vcsTime, vcsModified, biGoVersion, biGOOS, biGOARCH string
	var mainDirty bool
	if in.BuildInfo != nil {
		biGoVersion = strings.TrimSpace(in.BuildInfo.GoVersion)
		mainVer, mainDirty = strings.CutSuffix(strings.TrimSpace(in.BuildInfo.Main.Version), "+dirty")
		if mainVer == "(devel)" || pseudoVersionPattern.MatchString(mainVer) {
			mainVer = ""
		}
		for _, s := range in.BuildInfo.Settings {
			switch s.Key {
			case "vcs.revision":
				vcsRevision = strings.TrimSpace(s.Value)
			case "vcs.time":
				vcsTime = strings.TrimSpace(s.Value)
			case "vcs.modified":
				vcsModified = strings.TrimSpace(s.Value)
			case "GOOS":
				biGOOS = strings.TrimSpace(s.Value)
			case "GOARCH":
				biGOARCH = strings.TrimSpace(s.Value)
			}
		}
	}

	resolvedCommit := ldCommit
	var resolvedTime string
	dirty := ldDirty
	if resolvedCommit == "" {
		resolvedCommit = vcsRevision
		resolvedTime = vcsTime
		dirty = dirty || vcsModified == "true" || mainDirty
	} else if vcsRevision != "" && vcsRevision == resolvedCommit {
		resolvedTime = vcsTime
		dirty = dirty || vcsModified == "true" || mainDirty
	}

	resolvedChannel := ChannelDev
	if in.ReleaseBuild {
		switch ldChannel {
		case ChannelEdge:
			resolvedChannel = ChannelEdge
		case ChannelRelease:
			if v := cmp.Or(ldVersion, mainVer); v != "" && v != versionDev {
				resolvedChannel = ChannelRelease
			}
		case "":
			switch {
			case ldVersion == versionEdge:
				resolvedChannel = ChannelEdge
			case ldVersion != "" && ldVersion != versionDev:
				resolvedChannel = ChannelRelease
			}
		}
	}

	resolvedVersion := versionDev
	switch {
	case ldVersion != "":
		resolvedVersion = ldVersion
	case resolvedChannel == ChannelEdge:
		resolvedVersion = versionEdge
	case mainVer != "":
		resolvedVersion = mainVer
	}

	goos := cmp.Or(strings.TrimSpace(in.GOOS), biGOOS)
	goarch := cmp.Or(strings.TrimSpace(in.GOARCH), biGOARCH)
	platform := ""
	if goos != "" && goarch != "" {
		platform = goos + "/" + goarch
	}

	return Info{
		Version:    resolvedVersion,
		Channel:    resolvedChannel,
		Commit:     resolvedCommit,
		CommitTime: resolvedTime,
		Dirty:      dirty,
		GoVersion:  cmp.Or(biGoVersion, strings.TrimSpace(in.GoVersion)),
		Platform:   platform,
		Release:    in.ReleaseBuild,
	}
}

func (i Info) ShortCommit() string {
	if len(i.Commit) > 7 {
		return i.Commit[:7]
	}
	return i.Commit
}

func (i Info) ReleaseCommit() string {
	if i.Release && i.Channel == ChannelEdge && !i.Dirty {
		return i.Commit
	}
	return ""
}

func (i Info) Line(name string) string {
	ver := cmp.Or(i.Version, versionDev)
	short := i.ShortCommit()
	var detail string
	switch {
	case short != "" && i.Dirty:
		detail = " (" + short + ", dirty)"
	case short != "":
		detail = " (" + short + ")"
	case i.Dirty:
		detail = " (dirty)"
	}
	if name == "" {
		return ver + detail
	}
	return name + " " + ver + detail
}

func (i Info) Short() string {
	ver := cmp.Or(i.Version, versionDev)
	if ver == versionEdge {
		if short := i.ShortCommit(); short != "" {
			ver = versionEdge + "-" + short
		}
	}
	if i.Dirty {
		ver += "+dirty"
	}
	return ver
}
