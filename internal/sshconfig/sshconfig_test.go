package sshconfig_test

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/sshconfig"
)

// resolveCase is a set of config files and a target, with the settings
// expected for the local user "op" whose home is the test's directory.
type resolveCase struct {
	name string
	// files are written under the home directory. ".ssh/config" is the user
	// config and "etc/ssh/ssh_config" the system config. "{home}" in a file
	// is replaced by the home directory.
	files  map[string]string
	target string
	// want's strings may contain "{home}" too.
	want sshconfig.Settings
	// modes are the files' modes, where not 0600.
	modes map[string]os.FileMode
	// noSSH says why the case can't be compared with ssh -G, if it can't.
	noSSH string
	// sshFrom is the first OpenSSH version, major and minor, whose ssh -G
	// matches the case, if earlier ones differ.
	sshFrom [2]int
	// needsServices says the case names a service port, which ssh -G needs
	// /etc/services to resolve.
	needsServices bool
}

var defaultIdentityFiles = []string{
	"{home}/.ssh/id_rsa",
	"{home}/.ssh/id_ecdsa",
	"{home}/.ssh/id_ecdsa_sk",
	"{home}/.ssh/id_ed25519",
	"{home}/.ssh/id_ed25519_sk",
}

var resolveCases = []resolveCase{
	{
		name:   "no config gives the defaults",
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "a matching Host block sets every option",
		files: map[string]string{".ssh/config": `
Host web1
  HostName 10.0.0.1
  User admin
  Port 2222
  IdentityFile {home}/keys/web
  IdentitiesOnly yes
  IdentityAgent {home}/agent.sock
  ProxyJump bastion
  ConnectTimeout 15
`},
		target: "web1",
		want: sshconfig.Settings{
			HostName: "10.0.0.1", User: "admin", Port: 2222,
			IdentityFiles: []string{"{home}/keys/web"}, IdentitiesOnly: true,
			IdentityAgent: "{home}/agent.sock", ProxyJump: "bastion", ConnectTimeout: 15 * time.Second,
		},
	},
	{
		name: "a Host block for another host is skipped",
		files: map[string]string{".ssh/config": `
Host web2
  Port 2222
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "the first value set wins and identity files add up",
		files: map[string]string{".ssh/config": `
Port 1000
Host web1
  Port 2000
  User first
  IdentityFile {home}/a
Host web*
  User second
  IdentityFile {home}/b
Host *
  IdentitiesOnly yes
  ConnectTimeout 1m30s
`},
		target: "web1",
		want: sshconfig.Settings{
			HostName: "web1", User: "first", Port: 1000,
			IdentityFiles: []string{"{home}/a", "{home}/b"}, IdentitiesOnly: true, ConnectTimeout: 90 * time.Second,
		},
	},
	{
		name: "wildcards match any run and any single character",
		files: map[string]string{".ssh/config": `
Host db??
  User nope
Host w?b*.example.*
  User yes
`},
		target: "web1.example.com",
		want:   sshconfig.Settings{HostName: "web1.example.com", User: "yes", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "a negated pattern excludes a host the other patterns match",
		files: map[string]string{".ssh/config": `
Host * !web1
  User other
Host !db1 web*
  Port 2222
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 2222, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "a negated pattern alone matches nothing",
		files: map[string]string{".ssh/config": `
Host !db1
  User other
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "Host patterns are case-sensitive and the hostname is lowercased",
		files: map[string]string{".ssh/config": `
Host web1
  User lower
Host WEB1
  HostName Web1.Example.COM
`},
		target: "WEB1",
		want:   sshconfig.Settings{HostName: "web1.example.com", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "the target's user wins over the config's",
		files: map[string]string{".ssh/config": `
Host web1
  User admin
`},
		target: "deploy@web1",
		want:   sshconfig.Settings{HostName: "web1", User: "deploy", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "the target's user ends at its last @ and keeps its tokens",
		files:  map[string]string{".ssh/config": "User admin\n"},
		target: "%u@corp@web1",
		want:   sshconfig.Settings{HostName: "web1", User: "%u@corp", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "ProxyJump none switches jumping off for later blocks",
		files: map[string]string{".ssh/config": `
Host web1
  ProxyJump none
Host *
  ProxyJump bastion
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "keywords are case-insensitive, may be followed by = and arguments may be quoted",
		files: map[string]string{".ssh/config": `
# a comment
HOST web1
  hostname=10.0.0.1
  port = 2222
  IdentityFile "{home}/my keys/web"
  identitiesonly True  # trailing comment
  User a\ b
`},
		target: "web1",
		want: sshconfig.Settings{
			HostName: "10.0.0.1", User: "a b", Port: 2222,
			IdentityFiles: []string{"{home}/my keys/web"}, IdentitiesOnly: true,
		},
	},
	{
		name: "keywords for settings Resolve doesn't hold are ignored",
		files: map[string]string{".ssh/config": `
SomeOptionNobodyUses whatever
ServerAliveInterval 30
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles},
		noSSH:  "ssh rejects keywords it doesn't know",
	},
	{
		name: "Include reads files matching a glob in order, and a glob matching nothing is fine",
		files: map[string]string{
			".ssh/config": `
Include {home}/conf.d/*.conf {home}/missing/*
Host *
  User fallback
`,
			"conf.d/b.conf": "Host web1\n  User b\n  Port 2000\n",
			"conf.d/a.conf": "Host web1\n  User a\n",
			"conf.d/c.txt":  "Host web1\n  Port 3000\n",
			// A hidden file needs a pattern that starts with a dot.
			"conf.d/.hidden.conf": "Host web1\n  User hidden\n",
			// A directory the glob matches is skipped.
			"conf.d/sub.conf/x": "Port 3000\n",
		},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "a", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "[!...] in an Include glob negates",
		files:  withConfig(globFiles, `Include {home}/g/[!!]`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_star", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "^ in an Include glob bracket is a plain character",
		files:  withConfig(globFiles, `Include {home}/g/[^x]`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_x", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "an unclosed [ in an Include glob is a plain character",
		files:  withConfig(globFiles, `Include {home}/g/[z`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_br", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "] first in an Include glob bracket is a plain character",
		files:  withConfig(globFiles, `Include {home}/g/[]]`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_close", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "a range in an Include glob bracket",
		files:  withConfig(globFiles, `Include {home}/g/[x-y]`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_x", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "a reversed range in an Include glob bracket matches nothing",
		files:  withConfig(globFiles, `Include {home}/g/[y-x]`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "a backslash escapes a wildcard in an Include glob",
		files:  withConfig(globFiles, `Include {home}/g/\*`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_star", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "a backslash escapes a wildcard beside another wildcard",
		files:  withConfig(globFiles, `Include {home}/g/\**`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_star", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "a backslash escapes ] in an Include glob bracket",
		files:  withConfig(globFiles, `Include {home}/g/[\]]`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_close", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "a character class in an Include glob bracket",
		files:  withConfig(globFiles, `Include {home}/g/[[:upper:]]`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_B", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "a bracket can't match a leading dot",
		files:  withConfig(globFiles, `Include {home}/g/[.]hd/*`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "an escaped leading dot matches a dot",
		files:  withConfig(globFiles, `Include {home}/g/\.h?/*`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_hidden_dir", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "an Include glob goes through a symlinked directory",
		files:  withConfig(globFiles, `Include {home}/g/l*/f1`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_sub", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "an Include glob for names with a leading dot matches . and ..",
		files: map[string]string{
			".ssh/config": "Include {home}/d/e/.*/inc\n",
			"d/e/x":       "",
			"d/inc":       "User from_parent\n",
		},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_parent", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "an escaped slash in an Include path is a slash",
		files:  withConfig(globFiles, `Include {home}/g\/x`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_x", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "an escaped slash before a wildcard in an Include path is a slash",
		files:  withConfig(globFiles, `Include {home}/g\/[x]`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_x", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "Include sorts matches by byte order across directories",
		files: map[string]string{
			".ssh/config": "Include {home}/g/*/conf\n",
			"g/a/conf":    "User from_a\n",
			"g/a-b/conf":  "User from_a-b\n",
		},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_a-b", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "an included file readable by its group is fine",
		files: map[string]string{
			".ssh/config": "Include {home}/inc\n",
			"inc":         "User inc\n",
		},
		modes:  map[string]os.FileMode{"inc": 0o640},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "inc", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "Include may nest 16 deep, and the deepest file may include nothing",
		files: map[string]string{
			".ssh/config": "Include {home}/d/1\n",
			"d/1":         "Include {home}/d/2\n",
			"d/2":         "Include {home}/d/3\n",
			"d/3":         "Include {home}/d/4\n",
			"d/4":         "Include {home}/d/5\n",
			"d/5":         "Include {home}/d/6\n",
			"d/6":         "Include {home}/d/7\n",
			"d/7":         "Include {home}/d/8\n",
			"d/8":         "Include {home}/d/9\n",
			"d/9":         "Include {home}/d/10\n",
			"d/10":        "Include {home}/d/11\n",
			"d/11":        "Include {home}/d/12\n",
			"d/12":        "Include {home}/d/13\n",
			"d/13":        "Include {home}/d/14\n",
			"d/14":        "Include {home}/d/15\n",
			"d/15":        "Include {home}/d/16\n",
			"d/16":        "User deepest\nInclude {home}/nothing/*\n",
		},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "deepest", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "an empty argument is fine for a keyword Settings doesn't hold",
		files: map[string]string{".ssh/config": `
RemoteCommand printf ""
Host web1
  User admin
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "admin", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "a keyword may be double-quoted, and = after the quote is part of the argument",
		files:  map[string]string{".ssh/config": "\"User\"=bob\n\"Port\"2000\n\"HostName web1.example\n"},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "=bob", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "arguments split at spaces and tabs only, and trailing CR and form feed are dropped",
		files:  map[string]string{".ssh/config": "User\ta\rb\fc\vd\r\nPort 2000 \f\r\nHostName\rweb1.example\n"},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1.example", User: "a\rb\fc\vd", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "Match all may end a list of criteria",
		files: map[string]string{".ssh/config": `
Match host db1 all
  User nope
Match host=web1 all # comment
  Port 2000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "a target's user may hold ?, [, ~ and #",
		target: "a?[~#b@web1",
		want:   sshconfig.Settings{HostName: "web1", User: "a?[~#b", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "a target's user may hold a space and a *",
		target: "a b*@web1",
		want:   sshconfig.Settings{HostName: "web1", User: "a b*", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "a [ whose only ] is its first character is a plain character",
		files:  withConfig(globFiles, `Include {home}/g/[]a`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_br_close_a", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "a [ whose only ] is its escaped first character is a plain character",
		files:  withConfig(globFiles, `Include {home}/g/[\]`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_br_close", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "an unknown class in an Include glob bracket matches nothing",
		files:  withConfig(globFiles, `Include {home}/g/[[:foo:]x]`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "a class that takes an Include glob bracket's only ] matches nothing",
		files:  withConfig(globFiles, `Include {home}/g/[[:alpha:]`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles},
		noSSH:  "ssh crashes on it",
	},
	{
		name:   "an Include path keeps .., so it needs the directory before it",
		files:  withConfig(globFiles, `Include {home}/g/nope/../x {home}/g/sub/../y`),
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "from_y", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "a keyword may have a quote inside it or follow =, but not two",
		files:  map[string]string{".ssh/config": "Us\"er\" bob\n = Port 2000\n==HostName nope\n= =HostName nope\n"},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "bob", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "a leading dot in a file or directory name only matches a dot in the Include pattern",
		files: map[string]string{
			".ssh/config":    "Include {home}/inc/.* {home}/*/b.conf {home}/inc/?hidden\n",
			"inc/.dot":       "User dot\n",
			"inc/.hidden":    "ProxyJump hidden\n",
			".hide/b.conf":   "Port 1000\n",
			"visible/b.conf": "Port 2000\n",
		},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "dot", Port: 2000, IdentityFiles: defaultIdentityFiles, ProxyJump: "hidden"},
	},
	{
		name: "Include in a Host block only applies when the block matches, and Host lines in it end with the file",
		files: map[string]string{
			".ssh/config": `
Host db1
  Include {home}/db.conf
Host web1
  Include {home}/web.conf
  User web
`,
			"db.conf":  "User db\nHost *\n  Port 1000\nMatch all\n  Port 1000\n",
			"web.conf": "Port 2000\nHost other\n  ProxyJump nope\n",
		},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "web", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "a relative Include in the user config is under ~/.ssh, and ~ is the home directory",
		files: map[string]string{
			".ssh/config":          "Include conf.d/*\nInclude ~/other.conf\n",
			".ssh/conf.d/web.conf": "Host web1\n  User web\n",
			"other.conf":           "Port 2000\n",
		},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "web", Port: 2000, IdentityFiles: defaultIdentityFiles},
		noSSH:  "ssh would read the real ~/.ssh",
	},
	{
		name: "a relative Include path keeps .., and a file the user config includes may include ~ paths",
		files: map[string]string{
			".ssh/config": "Include nope/../a.conf sub/../b.conf\n",
			".ssh/a.conf": "User a\n",
			".ssh/b.conf": "Include ~/c.conf\n",
			".ssh/sub/x":  "",
			"c.conf":      "User c\n",
		},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "c", Port: 22, IdentityFiles: defaultIdentityFiles},
		noSSH:  "ssh would read the real ~/.ssh",
	},
	{
		name: "the system config is read after the user config, and a relative Include in it is under its directory",
		files: map[string]string{
			".ssh/config":                 "Host web1\n  User web\n",
			"etc/ssh/ssh_config":          "Include ssh_config.d/*.conf\n",
			"etc/ssh/ssh_config.d/a.conf": "User system\nPort 2000\n",
		},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "web", Port: 2000, IdentityFiles: defaultIdentityFiles},
		noSSH:  "ssh -F skips the system config",
	},
	{
		name:          "Port takes a service name",
		files:         map[string]string{".ssh/config": "Port https\n"},
		target:        "web1",
		want:          sshconfig.Settings{HostName: "web1", User: "op", Port: 443, IdentityFiles: defaultIdentityFiles},
		needsServices: true,
	},
	{
		name: "a backslash escapes a space outside quotes but not inside them",
		files: map[string]string{".ssh/config": `
User "a\ b\"c\'d\\e"
IdentityAgent {home}/a\ b
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: `a\ b"c'd\e`, Port: 22, IdentityFiles: defaultIdentityFiles, IdentityAgent: "{home}/a b"},
	},
	{
		name: "the same identity file is listed once",
		files: map[string]string{".ssh/config": `
IdentityFile {home}/a
Host *
  IdentityFile {home}/b
  IdentityFile {home}/a
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: []string{"{home}/a", "{home}/b"}},
	},
	{
		name: "ConnectTimeout none leaves the timeout unset, so a later one applies",
		files: map[string]string{".ssh/config": `
Host web1
  ConnectTimeout none
Host *
  ConnectTimeout 5
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles, ConnectTimeout: 5 * time.Second},
	},
	{
		name: "ProxyCommand none switches ProxyJump off",
		files: map[string]string{".ssh/config": `
Host web1
  ProxyCommand none
Host db1
  ProxyJump bastion
Host *
  ProxyCommand nc %h %p
  ProxyJump other
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "ProxyCommand none disables the proxy in any case",
		files:  map[string]string{".ssh/config": "ProxyCommand None\nProxyJump j\n"},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "ProxyJump none disables the proxy in any case",
		files:  map[string]string{".ssh/config": "ProxyJump NONE\nProxyJump j\n"},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "ProxyCommand none may follow any run of whitespace and =",
		files:  map[string]string{".ssh/config": "ProxyCommand= = none\nProxyJump j\n"},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:    "ProxyJump is the rest of the line, quotes and spaces included, up to a #",
		files:   map[string]string{".ssh/config": "ProxyJump = \"j\" k\\\\ l # comment\n"},
		target:  "web1",
		want:    sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles, ProxyJump: `"j" k\\ l`},
		sshFrom: [2]int{10, 1},
	},
	{
		name:   "ProxyJump none with a comment is a jump host named none",
		files:  map[string]string{".ssh/config": "ProxyJump none # c\nProxyJump j\n"},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles, ProxyJump: "none"},
	},
	{
		name:   "ProxyJump hops may have users, ports, service names and bracketed hosts",
		files:  map[string]string{".ssh/config": "ProxyJump x:https,[::1]:2222,a@b@c,-d;e,j%h,u@jump:22\n"},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles, ProxyJump: "x:https,[::1]:2222,a@b@c,-d;e,jweb1,u@jump:22"},
		noSSH:  "ssh -G prints ProxyJump's tokens unexpanded",
	},
	{
		name:          "ProxyJump hops may have users, ports, service names and bracketed hosts, as ssh -G prints them",
		files:         map[string]string{".ssh/config": "ProxyJump x:https,[::1]:2222,a@b@c,-d;e,u@jump:22\n"},
		target:        "web1",
		want:          sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles, ProxyJump: "x:https,[::1]:2222,a@b@c,-d;e,u@jump:22"},
		needsServices: true,
	},
	{
		name:   "an Include of an unknown user's home matches nothing",
		files:  map[string]string{".ssh/config": "Host other\nInclude ~no-such-moostack-user/config\nHost *\nInclude ~no-such-moostack-user\nUser after\n"},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "after", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "ProxyJump set before a ProxyCommand stays",
		files: map[string]string{".ssh/config": `
ProxyJump bastion
ProxyCommand nc %h %p
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles, ProxyJump: "bastion"},
	},
	{
		name:   "ConnectTimeout goes up to the largest int of seconds",
		files:  map[string]string{".ssh/config": "ConnectTimeout 35791394m7s\n"},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles, ConnectTimeout: 2147483647 * time.Second},
	},
	{
		name: "ConnectTimeout takes OpenSSH time units",
		files: map[string]string{".ssh/config": `
ConnectTimeout 1h2M3s
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles, ConnectTimeout: time.Hour + 2*time.Minute + 3*time.Second},
	},
	{
		name: "Match host matches the hostname set so far, Match originalhost the target",
		files: map[string]string{".ssh/config": `
Host web1
  HostName 10.0.0.1
Match originalhost web1 host 10.0.0.*
  User both
Match host web1
  Port 1000
Match host 10.0.0.1
  Port 2000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "10.0.0.1", User: "both", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "Match host and originalhost take comma-separated, case-insensitive patterns with negation",
		files: map[string]string{".ssh/config": `
Match host db*,!web2,WEB?
  User listed
Match originalhost *,!web1
  Port 1000
Match originalhost *,!WEB1
  Port 2000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "listed", Port: 22, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "Match user matches the remote user set so far",
		files: map[string]string{".ssh/config": `
Match user deploy
  User nope
  Port 1000
Host web1
  User admin
Match user adm*,!root
  Port 2000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "admin", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "Match user sees the target's user",
		files: map[string]string{".ssh/config": `
Match user deploy
  Port 2000
`},
		target: "deploy@web1",
		want:   sshconfig.Settings{HostName: "web1", User: "deploy", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "a criterion prefixed with ! is negated, and Match all always matches",
		files: map[string]string{".ssh/config": `
Match !host web1
  User nope
Match !all
  Port 1000
Match !host db1 originalhost web1
  User negated
Match all
  Port 2000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "negated", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "a Match criterion may be joined to its patterns with =",
		files: map[string]string{".ssh/config": `
Match originalhost=web1 host=web*
  Port 2000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "Host after Match starts a new block",
		files: map[string]string{".ssh/config": `
Match host db1
  User nope
Host *
  Port 2000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "tokens expand in HostName, User and IdentityAgent",
		files: map[string]string{".ssh/config": `
Host web1
  HostName %h.Example.com
  User %u-%h-%p-%%
  Port 2222
  IdentityAgent ~/agents/%r/%h:%p-%u-%d
`},
		target: "web1",
		want: sshconfig.Settings{
			HostName: "web1.example.com", User: "op-web1.example.com-2222-%", Port: 2222, IdentityFiles: defaultIdentityFiles,
			IdentityAgent: "{home}/agents/op-web1.example.com-2222-%/web1.example.com:2222-op-{home}",
		},
		sshFrom: [2]int{10, 0},
	},
	{
		name: "tokens and ~ expand in IdentityFile and ProxyJump",
		files: map[string]string{".ssh/config": `
Host web1
  User admin
  Port 2222
  IdentityFile ~/.ssh/%r@%h-%p
  IdentityFile %d/keys/%u
  ProxyJump jump-%r@%h
`},
		target: "web1",
		want: sshconfig.Settings{
			HostName: "web1", User: "admin", Port: 2222,
			IdentityFiles: []string{"{home}/.ssh/admin@web1-2222", "{home}/keys/op"},
			ProxyJump:     "jump-admin@web1",
		},
		noSSH: "ssh -G prints IdentityFile and ProxyJump unexpanded",
	},
	{
		name: "Match host sees HostName with %h expanded",
		files: map[string]string{".ssh/config": `
Host web1
  HostName %h.example.com
Match host web1.example.com
  Port 2000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1.example.com", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "~user is that user's home directory",
		files: map[string]string{".ssh/config": `
IdentityAgent ~root
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles, IdentityAgent: "/root/"},
	},
	{
		name: "the IdentityAgent values that name an environment variable stay as they are",
		files: map[string]string{".ssh/config": `
Host web1
  IdentityAgent $MY_AGENT
Host *
  IdentityAgent SSH_AUTH_SOCK
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 22, IdentityFiles: defaultIdentityFiles, IdentityAgent: "$MY_AGENT"},
	},
	{
		name: "Match exec matches when its command exits with status 0",
		files: map[string]string{".ssh/config": `
Match exec "exit 3"
  User nope
Match !exec true
  User nope
Match exec true
  User ran
Match !exec "exit 1"
  Port 2000
Match EXEC=false
  IdentitiesOnly yes
Match exec=true
  ConnectTimeout 7
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "ran", Port: 2000, IdentityFiles: defaultIdentityFiles, ConnectTimeout: 7 * time.Second},
	},
	{
		name: "Match exec isn't run once an earlier criterion has failed, and is before a later one fails",
		files: map[string]string{".ssh/config": `
Match host db1 exec "touch {home}/after-host"
  User nope
Match exec false exec "touch {home}/after-exec"
  User nope
Match exec "touch {home}/before-host" host db1
  User nope
Match exec "test ! -e {home}/after-host && test ! -e {home}/after-exec"
  User skipped
Match exec "test -e {home}/before-host"
  Port 2000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "skipped", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "Match exec in a file included from a block that doesn't apply isn't run",
		files: map[string]string{
			".ssh/config": "Host db1\n  Include {home}/db.conf\nMatch exec \"test ! -e {home}/included\"\n  Port 2000\n",
			"db.conf":     "Match exec \"touch {home}/included\"\n  User nope\nMatch !exec \"touch {home}/included\"\n  User nope\n",
		},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles},
		noSSH:  "OpenSSH up to 10.6 runs it",
	},
	{
		name: "Match exec in a file included from a block that applies is run",
		files: map[string]string{
			".ssh/config": "Host web1\n  Include {home}/web.conf\nMatch exec \"test -e {home}/included\"\n  Port 2000\n",
			"web.conf":    "Match exec \"touch {home}/included\"\n  User included\n",
		},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "included", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "Match exec in a file the system config includes",
		files: map[string]string{
			"etc/ssh/ssh_config": "Include {home}/etc/ssh/ssh_config.d/*.conf\n",
			"etc/ssh/ssh_config.d/50-term.conf": `
Match exec "/bin/sh -c '[ x$MOOSTACK_NOT_SET = xterm ] && [ ! -f ~/.config/none ]'"
    SetEnv TERM=xterm-256color
    Port 1000
Match exec "/bin/sh -c '[ x$MOOSTACK_NOT_SET = x ] && [ ! -f {home}/none ]'"
    SetEnv TERM=xterm-256color
    Port 2000
`,
		},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles},
		noSSH:  "ssh -F reads no system config",
	},
	{
		name: "Match exec's %k is the hostname set so far without a HostKeyAlias that applies",
		files: map[string]string{".ssh/config": `
Host db1
  HostKeyAlias nope
Host web1
  HostName real.example.com
Match exec "test %k = real.example.com"
  Port 2000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "real.example.com", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "Match exec's %j is the last hop's host as ProxyJump writes it",
		files: map[string]string{".ssh/config": `
Host web1
  ProxyJump a@first:1,%h-jump
Match exec "test %j = %%h-jump"
  Port 2000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles, ProxyJump: "a@first:1,web1-jump"},
		noSSH:  "ssh -G prints ProxyJump's tokens unexpanded",
	},
	{
		name: "Match exec's %j stays the first ProxyJump's after one in a block that doesn't apply",
		files: map[string]string{".ssh/config": `
Host web1
  ProxyJump first,second
Host db1
  ProxyJump other
Host *
  ProxyJump third
Match exec "test %j = second"
  Port 2000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles, ProxyJump: "first,second"},
	},
	{
		name: "Match exec's %j is empty when the last hop is none",
		files: map[string]string{".ssh/config": `
Host web1
  ProxyJump first,u@NONE:22
Match exec "test x%jx = xx"
  Port 2000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles, ProxyJump: "first,u@NONE:22"},
	},
	{
		name: "a quoted # among Match criteria starts a comment",
		files: map[string]string{".ssh/config": `
Match host web1 "#" host db1
  Port 2000
Match exec true "#exec" false
  User comment
Match all "#c"
  IdentitiesOnly yes
Match host=web1 all "# c" x
  ConnectTimeout 7
Match !all "#c"
  IdentityAgent none
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "comment", Port: 2000, IdentityFiles: defaultIdentityFiles, IdentitiesOnly: true, ConnectTimeout: 7 * time.Second},
	},
	{
		name: "Match exec expands the tokens of what the config has set so far",
		files: map[string]string{".ssh/config": `
Match exec "test %h/%n/%p/%k/%r/x%jx/%% = Web1/Web1/22/Web1/%u/xx/$(printf '\045')"
  HostName %h.Example.com
  Port 2200
  HostKeyAlias alias1
  HostKeyAlias alias2
  User deploy
  ProxyJump a@first:1,b@[::1]:2
Match exec "test %h/%n/%p/%k/%r/%j = Web1.Example.com/Web1/2200/alias1/deploy/::1"
  IdentitiesOnly yes
`},
		target: "Web1",
		want: sshconfig.Settings{HostName: "web1.example.com", User: "deploy", Port: 2200, IdentityFiles: defaultIdentityFiles,
			IdentitiesOnly: true, ProxyJump: "a@first:1,b@[::1]:2", HostKeyAlias: "alias1"},
	},
	{
		name: "Match exec's %r is the target's user, or User before its tokens are expanded",
		files: map[string]string{".ssh/config": `
Host web1
  User %u-x
Match exec "test %r = alice"
  Port 1000
Match exec "test %r = %%u-x"
  Port 2000
`},
		target:  "web1",
		want:    sshconfig.Settings{HostName: "web1", User: "op-x", Port: 2000, IdentityFiles: defaultIdentityFiles},
		sshFrom: [2]int{10, 0},
	},
	{
		name:   "Match exec's %r is the target's user",
		files:  map[string]string{".ssh/config": "User nope\nMatch exec \"test %r = alice\"\n  Port 2000\n"},
		target: "alice@web1",
		want:   sshconfig.Settings{HostName: "web1", User: "alice", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name: "Match exec's %j is the last jump host, and empty when ProxyJump is none",
		files: map[string]string{".ssh/config": `
Host web1
  ProxyJump a@first,second:22 # the bastions
Host db1
  ProxyJump none
Host *
  ProxyJump nope
Match exec "test x%jx = xsecondx"
  Port 2000
Match exec "test x%jx = xx"
  Port 3000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles, ProxyJump: "a@first,second:22"},
	},
	{
		name:   "Match exec's %j is empty when ProxyJump is none",
		files:  map[string]string{".ssh/config": "ProxyJump none\nProxyJump nope\nMatch exec \"test x%jx = xx\"\n  Port 2000\n"},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "Match exec expands the local user's name and home",
		files:  map[string]string{".ssh/config": "Match exec \"test %u:%d = op:{home}\"\n  Port 2000\n"},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles},
		noSSH:  "ssh takes the name and home of the account it runs as",
	},
	{
		name: "Match exec expands the user's ID and the local hostname, whole and up to its first dot",
		files: map[string]string{".ssh/config": `
Match exec "test %i = $(id -u)"
  User id
Match exec "test %l = $(uname -n)"
  Port 2000
Match exec "test %L = $(uname -n | cut -d. -f1)"
  IdentitiesOnly yes
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "id", Port: 2000, IdentityFiles: defaultIdentityFiles, IdentitiesOnly: true},
	},
	{
		name: "Match exec leaves environment variables to the shell",
		files: map[string]string{".ssh/config": `
Match exec "test ${HOME} = $HOME && test -z ${MOOSTACK_NOT_SET}"
  Port 2000
`},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
	{
		name:   "Match exec's command reads and writes /dev/null",
		files:  map[string]string{".ssh/config": "Match exec \"test /dev/stdin -ef /dev/null && test /dev/stdout -ef /dev/null\"\n  Port 2000\n"},
		target: "web1",
		want:   sshconfig.Settings{HostName: "web1", User: "op", Port: 2000, IdentityFiles: defaultIdentityFiles},
	},
}

// errorCase is a malformed config and the start of the error it gives.
type errorCase struct {
	name string
	// files are written as in resolveCase.
	files map[string]string
	modes map[string]os.FileMode
	// target is "web1" if empty.
	target string
	// wantErr is the start of the error, with "{home}" for the home
	// directory.
	wantErr string
	// sshAccepts says ssh -G accepts the config, and why.
	sshAccepts string
	// sshRefusesFrom is the first OpenSSH version, major and minor, whose
	// ssh -G refuses the config, if earlier ones accept it.
	sshRefusesFrom [2]int
}

var errorCases = []errorCase{
	{
		name:    "a port that is out of range",
		files:   map[string]string{".ssh/config": "Host web1\n  Port 0\n"},
		wantErr: `{home}/.ssh/config:2: bad port "0"`,
	},
	{
		name:    "a port that isn't a number or a service, in a block that doesn't match",
		files:   map[string]string{".ssh/config": "Host db1\n  Port nosuchservice\n"},
		wantErr: `{home}/.ssh/config:2: bad port "nosuchservice"`,
	},
	{
		name:    "an option with two arguments",
		files:   map[string]string{".ssh/config": "\nHostName a b\n"},
		wantErr: `{home}/.ssh/config:2: keyword hostname has extra arguments`,
	},
	{
		name:    "a keyword without an argument",
		files:   map[string]string{".ssh/config": "Host web1\n  User\n"},
		wantErr: `{home}/.ssh/config:2: no argument after keyword "user"`,
	},
	{
		name:    "an empty quoted argument",
		files:   map[string]string{".ssh/config": "Host web1 \"\"\n"},
		wantErr: `{home}/.ssh/config:1: keyword host has an empty argument`,
	},
	{
		name:    "an empty quoted value",
		files:   map[string]string{".ssh/config": "Host web1\n  User ''\n"},
		wantErr: `{home}/.ssh/config:2: keyword user has an empty argument`,
	},
	{
		name:    "an empty quoted Match pattern",
		files:   map[string]string{".ssh/config": "Match host \"\"\n"},
		wantErr: `{home}/.ssh/config:1: keyword match has an empty argument`,
	},
	{
		name:    "an unterminated quote",
		files:   map[string]string{".ssh/config": "IdentityFile \"~/my key\n"},
		wantErr: `{home}/.ssh/config:1: unterminated quote`,
	},
	{
		name:    "a flag that isn't yes or no",
		files:   map[string]string{".ssh/config": "IdentitiesOnly maybe\n"},
		wantErr: `{home}/.ssh/config:1: bad yes/no value "maybe"`,
	},
	{
		name:    "a time with an unknown unit",
		files:   map[string]string{".ssh/config": "ConnectTimeout 5x\n"},
		wantErr: `{home}/.ssh/config:1: bad time value "5x"`,
	},
	{
		name:    "a time past the largest int of seconds",
		files:   map[string]string{".ssh/config": "ConnectTimeout 2147483648\n"},
		wantErr: `{home}/.ssh/config:1: bad time value "2147483648"`,
	},
	{
		name:    "a time whose parts only overflow added up",
		files:   map[string]string{".ssh/config": "ConnectTimeout 1h2147483647s\n"},
		wantErr: `{home}/.ssh/config:1: bad time value "1h2147483647s"`,
	},
	{
		name:    "a time that overflows a 64-bit duration",
		files:   map[string]string{".ssh/config": "ConnectTimeout 9223372037\n"},
		wantErr: `{home}/.ssh/config:1: bad time value "9223372037"`,
	},
	{
		name:    "a time with a unit too large for its number",
		files:   map[string]string{".ssh/config": "ConnectTimeout 3551w\n"},
		wantErr: `{home}/.ssh/config:1: bad time value "3551w"`,
	},
	{
		name:    "an empty time",
		files:   map[string]string{".ssh/config": "ConnectTimeout \"\"\n"},
		wantErr: `{home}/.ssh/config:1: keyword connecttimeout has an empty argument`,
	},
	{
		name: "an included file others can write to",
		files: map[string]string{
			".ssh/config": "Host *\n  Include {home}/inc\n",
			"inc":         "HostName elsewhere\n",
		},
		modes:   map[string]os.FileMode{"inc": 0o602},
		wantErr: `{home}/.ssh/config:2: bad owner or permissions on {home}/inc`,
	},
	{
		name: "an included file its group can write to, through a symlink",
		files: map[string]string{
			".ssh/config": "Include {home}/link\n",
			"inc":         "HostName elsewhere\n",
			"link":        "-> {home}/inc",
		},
		modes:      map[string]os.FileMode{"inc": 0o620},
		wantErr:    `{home}/.ssh/config:1: bad owner or permissions on {home}/link`,
		sshAccepts: "Debian's and Ubuntu's ssh accept a file that only its owner's own group can write to",
	},
	{
		name: "a directory an Include glob matches, which others can write to",
		files: map[string]string{
			".ssh/config":     "Include {home}/conf.d/*\n",
			"conf.d/sub/file": "User sub\n",
		},
		modes:   map[string]os.FileMode{"conf.d/sub": 0o777},
		wantErr: `{home}/.ssh/config:1: bad owner or permissions on {home}/conf.d/sub`,
	},
	{
		name:       "a ~ Include path in the system config",
		files:      map[string]string{"etc/ssh/ssh_config": "\nInclude ~/extra\n"},
		wantErr:    `{home}/etc/ssh/ssh_config:2: bad Include path "~/extra": ~ is only allowed in the user config`,
		sshAccepts: "ssh -F doesn't read the system config",
	},
	{
		name:       "an ssh:// target",
		target:     "ssh://bob@web1:2222",
		wantErr:    `target "ssh://bob@web1:2222": ssh:// targets aren't supported`,
		sshAccepts: "ssh supports ssh:// targets",
	},
	{
		name:       "an environment variable in an Include path",
		files:      map[string]string{".ssh/config": "Include ${HOME}/inc\n"},
		wantErr:    `{home}/.ssh/config:1: Include path "${HOME}/inc" has a token or environment variable, which isn't supported`,
		sshAccepts: "ssh expands environment variables in Include",
	},
	{
		name:       "a token in an Include path",
		files:      map[string]string{".ssh/config": "\nInclude {home}/%h.conf\n"},
		wantErr:    `{home}/.ssh/config:2: Include path "{home}/%h.conf" has a token or environment variable, which isn't supported`,
		sshAccepts: "ssh expands tokens in Include",
	},
	{
		name:       "a quoted ProxyCommand none, which is a command",
		files:      map[string]string{".ssh/config": "ProxyCommand \"none\"\nProxyJump j\n"},
		wantErr:    `{home}/.ssh/config:1: ProxyCommand isn't supported`,
		sshAccepts: "ssh supports ProxyCommand",
	},
	{
		name:       "a ProxyCommand none with a comment, which is a command",
		files:      map[string]string{".ssh/config": "ProxyCommand none # c\nProxyJump j\n"},
		wantErr:    `{home}/.ssh/config:1: ProxyCommand isn't supported`,
		sshAccepts: "ssh supports ProxyCommand",
	},
	{
		name:    "a ProxyJump port that isn't a number or a service",
		files:   map[string]string{".ssh/config": "ProxyJump jump:nosuchservice\n"},
		wantErr: `{home}/.ssh/config:1: bad ProxyJump "jump:nosuchservice"`,
	},
	{
		name:    "a ProxyJump port out of range",
		files:   map[string]string{".ssh/config": "ProxyJump jump:0\n"},
		wantErr: `{home}/.ssh/config:1: bad ProxyJump "jump:0"`,
	},
	{
		name:    "a ProxyJump with an empty hop",
		files:   map[string]string{".ssh/config": "ProxyJump jump,,other\n"},
		wantErr: `{home}/.ssh/config:1: bad ProxyJump "jump,,other"`,
	},
	{
		name:    "a ProxyJump starting with a comma",
		files:   map[string]string{".ssh/config": "ProxyJump ,jump\n"},
		wantErr: `{home}/.ssh/config:1: bad ProxyJump ",jump"`,
	},
	{
		name:    "a ProxyJump ending with a comma",
		files:   map[string]string{".ssh/config": "ProxyJump jump,\n"},
		wantErr: `{home}/.ssh/config:1: bad ProxyJump "jump,"`,
	},
	{
		name:    "a ProxyJump hop with an empty host",
		files:   map[string]string{".ssh/config": "ProxyJump u@\n"},
		wantErr: `{home}/.ssh/config:1: bad ProxyJump "u@"`,
	},
	{
		name:    "a ProxyJump hop with an empty user",
		files:   map[string]string{".ssh/config": "ProxyJump @jump\n"},
		wantErr: `{home}/.ssh/config:1: bad ProxyJump "@jump"`,
	},
	{
		name:    "a ProxyJump hop with an unbracketed IPv6 address",
		files:   map[string]string{".ssh/config": "ProxyJump ::1\n"},
		wantErr: `{home}/.ssh/config:1: bad ProxyJump "::1"`,
	},
	{
		name:    "a ProxyJump whose port is a token",
		files:   map[string]string{".ssh/config": "ProxyJump jump-%r@%h:%p\n"},
		wantErr: `{home}/.ssh/config:1: bad ProxyJump "jump-%r@%h:%p"`,
	},
	{
		name:    "a malformed ProxyJump in a block that doesn't match",
		files:   map[string]string{".ssh/config": "Host other\n  ProxyJump jump:abc\n"},
		wantErr: `{home}/.ssh/config:2: bad ProxyJump "jump:abc"`,
	},
	{
		name:    "a malformed ProxyJump after a proxy is set",
		files:   map[string]string{".ssh/config": "ProxyJump a\nProxyJump b:abc\n"},
		wantErr: `{home}/.ssh/config:2: bad ProxyJump "b:abc"`,
	},
	{
		name:       "an ssh:// ProxyJump hop",
		files:      map[string]string{".ssh/config": "ProxyJump a,ssh://u@jump:22\n"},
		wantErr:    `{home}/.ssh/config:1: bad ProxyJump "a,ssh://u@jump:22": ssh:// jump hosts aren't supported`,
		sshAccepts: "ssh supports ssh:// jump hosts",
	},
	{
		name:    "a ProxyJump that is only a comment",
		files:   map[string]string{".ssh/config": "ProxyJump #c\n"},
		wantErr: `{home}/.ssh/config:1: bad ProxyJump "#c"`,
	},
	{
		name:       "a user config others can write to",
		files:      map[string]string{".ssh/config": "User me\n"},
		modes:      map[string]os.FileMode{".ssh/config": 0o666},
		wantErr:    `bad owner or permissions on {home}/.ssh/config`,
		sshAccepts: "ssh -F doesn't check the file's permissions",
	},
	{
		name:    "Match all followed by another criterion",
		files:   map[string]string{".ssh/config": "Match host web1 all user op\n"},
		wantErr: `{home}/.ssh/config:1: Match all can't be combined with other criteria`,
	},
	{
		name:    "Match all twice",
		files:   map[string]string{".ssh/config": "Match all all\n"},
		wantErr: `{home}/.ssh/config:1: Match all can't be combined with other criteria`,
	},
	{
		name:    "a Match criterion with = and no patterns",
		files:   map[string]string{".ssh/config": "Match host=\n"},
		wantErr: `{home}/.ssh/config:1: missing argument for Match host`,
	},
	{
		name:    "a target with an empty user",
		target:  "@web1",
		wantErr: `target "@web1": empty user`,
	},
	{
		name:       "a target with an empty host",
		target:     "bob@",
		wantErr:    `target "bob@": empty host`,
		sshAccepts: "ssh -G prints an empty hostname, which can't be connected to",
	},
	{
		name:    "a target starting with -",
		target:  "-web1",
		wantErr: `target "-web1": user or host starts with -`,
	},
	{
		name:    "a target host starting with -",
		target:  "bob@-web1",
		wantErr: `target "bob@-web1": user or host starts with -`,
	},
	{
		name:    "a target user with a shell character",
		target:  "a'b@web1",
		wantErr: `target "a'b@web1": the user has a character OpenSSH refuses`,
	},
	{
		name:    "a target user with - after a space",
		target:  "a -b@web1",
		wantErr: `target "a -b@web1": the user has a character OpenSSH refuses`,
	},
	{
		name:    "a target user ending in a backslash",
		target:  `a\@web1`,
		wantErr: `target "a\\@web1": the user has a character OpenSSH refuses`,
	},
	{
		name:           "a target user with a $",
		target:         "a$b@web1",
		wantErr:        `target "a$b@web1": the user has a character OpenSSH refuses`,
		sshRefusesFrom: [2]int{10, 1},
	},
	{
		name:           "a target user with a backslash inside",
		target:         `a\b@web1`,
		wantErr:        `target "a\\b@web1": the user has a character OpenSSH refuses`,
		sshRefusesFrom: [2]int{10, 1},
	},
	{
		name:           "a target user with a newline",
		target:         "a\ntouch x\n#@web1",
		wantErr:        `target "a\ntouch x\n#@web1": the user has a character OpenSSH refuses`,
		sshRefusesFrom: [2]int{10, 1},
	},
	{
		name:           "a target user with a tab",
		target:         "a\tb@web1",
		wantErr:        `target "a\tb@web1": the user has a character OpenSSH refuses`,
		sshRefusesFrom: [2]int{10, 1},
	},
	{
		name:           "a target user with a delete character",
		target:         "a\x7fb@web1",
		wantErr:        `target "a\x7fb@web1": the user has a character OpenSSH refuses`,
		sshRefusesFrom: [2]int{10, 1},
	},
	{
		name:    "a target host with a shell character",
		target:  "web1;x",
		wantErr: `target "web1;x": the host has a character OpenSSH refuses`,
	},
	{
		name:    "a target host with a space",
		target:  "bob@web 1",
		wantErr: `target "bob@web 1": the host has a character OpenSSH refuses`,
	},
	{
		name:       "a Match criterion Resolve doesn't support",
		files:      map[string]string{".ssh/config": "Host *\n\nMatch host web1 localuser op\n  Port 2000\n"},
		wantErr:    `{home}/.ssh/config:3: unsupported Match criterion "localuser"`,
		sshAccepts: "ssh supports localuser",
	},
	{
		name:    "Match exec without a command",
		files:   map[string]string{".ssh/config": "Match exec\n"},
		wantErr: `{home}/.ssh/config:1: missing argument for Match exec`,
	},
	{
		name:    "Match exec with = and no command",
		files:   map[string]string{".ssh/config": "Match exec=\n"},
		wantErr: `{home}/.ssh/config:1: missing argument for Match exec`,
	},
	{
		name:    "Match exec with a command that starts with #",
		files:   map[string]string{".ssh/config": "Match exec \"#true\"\n"},
		wantErr: `{home}/.ssh/config:1: missing argument for Match exec`,
	},
	{
		name:    "Match exec with = and a command that starts with #",
		files:   map[string]string{".ssh/config": "Match exec=#true\n"},
		wantErr: `{home}/.ssh/config:1: missing argument for Match exec`,
	},
	{
		name:    "a Match with a quoted comment and no criterion",
		files:   map[string]string{".ssh/config": "Match \"#host\" web1\n  Port 2000\n"},
		wantErr: `{home}/.ssh/config:1: Match has no criterion`,
	},
	{
		name:    "a Match with a quoted comment and no criterion, in a file included from a block that doesn't apply",
		files:   map[string]string{".ssh/config": "Host db1\n  Include {home}/db.conf\n", "db.conf": "Match \"#host\"\n"},
		wantErr: `{home}/db.conf:1: Match has no criterion`,
	},
	{
		name:    "Match all joined to an argument",
		files:   map[string]string{".ssh/config": "Match all=web1\n  Port 2000\n"},
		wantErr: `{home}/.ssh/config:1: unsupported Match criterion "all"`,
	},
	{
		name:    "Match all after two criteria",
		files:   map[string]string{".ssh/config": "Match host web1 user * all\n"},
		wantErr: `{home}/.ssh/config:1: Match all can't be combined with other criteria`,
	},
	{
		name:    "Match host with a pattern that starts with #",
		files:   map[string]string{".ssh/config": "Match host \"#web1\"\n"},
		wantErr: `{home}/.ssh/config:1: missing argument for Match host`,
	},
	{
		name:    "an unknown token in a Match exec of a file included from a block that doesn't apply",
		files:   map[string]string{".ssh/config": "Host db1\n  Include {home}/db.conf\n", "db.conf": "Match exec \"test %z\"\n"},
		wantErr: `{home}/db.conf:1: Match exec has an unknown token %z`,
	},
	{
		name:    "Match exec with an empty command",
		files:   map[string]string{".ssh/config": "Match exec \"\"\n"},
		wantErr: `{home}/.ssh/config:1: keyword match has an empty argument`,
	},
	{
		name:    "a token Match exec doesn't take",
		files:   map[string]string{".ssh/config": "Match exec \"test %T\"\n"},
		wantErr: `{home}/.ssh/config:1: Match exec has an unknown token %T`,
	},
	{
		name:    "an unknown token in a Match exec that isn't run",
		files:   map[string]string{".ssh/config": "Match host db1 exec \"test %z\"\n"},
		wantErr: `{home}/.ssh/config:1: Match exec has an unknown token %z`,
	},
	{
		name:    "a Match exec that ends in a lone %",
		files:   map[string]string{".ssh/config": "Match exec \"echo %\"\n"},
		wantErr: `{home}/.ssh/config:1: Match exec ends in a lone %`,
	},
	{
		name:    "a Match exec command that a signal ends",
		files:   map[string]string{".ssh/config": "Host web1\n  Port 2000\nMatch exec \"kill -9 $$\"\n"},
		wantErr: `{home}/.ssh/config:3: Match exec "kill -9 $$": signal: killed`,
	},
	{
		name:    "a HostKeyAlias with two arguments",
		files:   map[string]string{".ssh/config": "HostKeyAlias a b\n"},
		wantErr: `{home}/.ssh/config:1: keyword hostkeyalias has extra arguments at end of line`,
	},
	{
		name:       "a ProxyCommand that applies",
		files:      map[string]string{".ssh/config": "Host web1\n  ProxyCommand nc %h %p\nProxyJump bastion\n"},
		wantErr:    `{home}/.ssh/config:2: ProxyCommand isn't supported`,
		sshAccepts: "ssh supports ProxyCommand",
	},
	{
		name:    "Match all with another criterion",
		files:   map[string]string{".ssh/config": "Match all host web1\n"},
		wantErr: `{home}/.ssh/config:1: Match all can't be combined with other criteria`,
	},
	{
		name:    "a Match criterion without its patterns",
		files:   map[string]string{".ssh/config": "Match host\n"},
		wantErr: `{home}/.ssh/config:1: missing argument for Match host`,
	},
	{
		name: "an error in an included file names that file",
		files: map[string]string{
			".ssh/config":   "Host *\n  Include {home}/conf.d/*\n",
			"conf.d/a.conf": "Host web1\n  Port 0\n",
		},
		wantErr: `{home}/conf.d/a.conf:2: bad port "0"`,
	},
	{
		name:    "a file that includes itself",
		files:   map[string]string{".ssh/config": "Include {home}/.ssh/config\n"},
		wantErr: `{home}/.ssh/config:1: too many nested Include levels`,
	},
	{
		name:       "a token OpenSSH doesn't know",
		files:      map[string]string{".ssh/config": "Host web1\n  IdentityFile ~/.ssh/%z\n"},
		wantErr:    `{home}/.ssh/config:2: IdentityFile has an unknown token %z`,
		sshAccepts: "ssh -G doesn't expand IdentityFile",
	},
	{
		name:           "the remote user in User",
		files:          map[string]string{".ssh/config": "User %r\n"},
		wantErr:        `{home}/.ssh/config:1: User has an unknown token %r`,
		sshRefusesFrom: [2]int{10, 0},
	},
	{
		name:    "a port in HostName",
		files:   map[string]string{".ssh/config": "HostName %h-%p\n"},
		wantErr: `{home}/.ssh/config:1: HostName has an unknown token %p`,
	},
	{
		name:       "the local user in ProxyJump",
		files:      map[string]string{".ssh/config": "ProxyJump %u@jump\n"},
		wantErr:    `{home}/.ssh/config:1: ProxyJump has an unknown token %u`,
		sshAccepts: "ssh -G doesn't expand ProxyJump",
	},
	{
		name:       "an environment variable in a path",
		files:      map[string]string{".ssh/config": "IdentityAgent ${XDG_RUNTIME_DIR}/agent\n"},
		wantErr:    `{home}/.ssh/config:1: IdentityAgent uses an environment variable, which isn't supported`,
		sshAccepts: "ssh supports environment variables",
	},
}

func TestResolveErrors(t *testing.T) {
	for _, c := range errorCases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			writeFiles(t, home, c.files, c.modes)
			_, err := sshconfig.Resolve(t.Context(), cmp.Or(c.target, "web1"), sshconfig.Options{
				UserConfig:   filepath.Join(home, ".ssh", "config"),
				SystemConfig: filepath.Join(home, "etc", "ssh", "ssh_config"),
				LocalUser:    "op",
				Home:         home,
			})
			want := strings.ReplaceAll(c.wantErr, "{home}", home)
			if err == nil || !strings.HasPrefix(err.Error(), want) {
				t.Fatalf("got error %v, want one starting %q", err, want)
			}
		})
	}
}

// TestErrorsMatchOpenSSH checks that ssh -G rejects the malformed configs
// too, unless the case says why it doesn't.
func TestErrorsMatchOpenSSH(t *testing.T) {
	if _, err := exec.LookPath("ssh"); err != nil {
		t.Skip("ssh is not installed")
	}
	for _, c := range errorCases {
		t.Run(c.name, func(t *testing.T) {
			if c.sshAccepts != "" {
				t.Skip(c.sshAccepts)
			}
			if v := sshVersion(t); v[0] < c.sshRefusesFrom[0] || v[0] == c.sshRefusesFrom[0] && v[1] < c.sshRefusesFrom[1] {
				t.Skipf("OpenSSH %d.%d accepts it", v[0], v[1])
			}
			dir := t.TempDir()
			writeFiles(t, dir, c.files, c.modes)
			config := filepath.Join(dir, ".ssh", "config")
			if _, err := os.Stat(config); err != nil {
				config = os.DevNull
			}
			out, err := exec.Command("ssh", "-G", "-F", config, "--", cmp.Or(c.target, "web1")).CombinedOutput()
			if err == nil {
				t.Errorf("ssh -G accepted the config:\n%s", out)
			}
		})
	}
}

// sshVersion is the major and minor version of the installed ssh.
func sshVersion(t testing.TB) [2]int {
	t.Helper()
	out, err := exec.Command("ssh", "-V").CombinedOutput()
	var v [2]int
	if _, scanErr := fmt.Sscanf(string(out), "OpenSSH_%d.%d", &v[0], &v[1]); err != nil || scanErr != nil {
		t.Fatalf("ssh -V: %v, %v: %s", err, scanErr, out)
	}
	return v
}

// TestMain runs the tests with /bin/sh as the shell of Match exec.
func TestMain(m *testing.M) {
	os.Setenv("SHELL", "/bin/sh")
	os.Exit(m.Run())
}

// globFiles are names to try Include globs on.
var globFiles = map[string]string{
	"g/x":      "User from_x\n",
	"g/y":      "User from_y\n",
	"g/[z":     "User from_br\n",
	"g/[a":     "User from_br_a\n",
	"g/[]a":    "User from_br_close_a\n",
	"g/[]":     "User from_br_close\n",
	"g/]":      "User from_close\n",
	"g/!":      "User from_bang\n",
	"g/*":      "User from_star\n",
	"g/B":      "User from_B\n",
	"g/b":      "User from_b\n",
	"g/ab":     "User from_ab\n",
	"g/sub/f1": "User from_sub\n",
	"g/.hd/f":  "User from_hidden_dir\n",
	"g/link":   "-> {home}/g/sub",
}

// withConfig is files with a user config added.
func withConfig(files map[string]string, config string) map[string]string {
	files = maps.Clone(files)
	files[".ssh/config"] = config
	return files
}

// writeFiles writes files under home, then sets the modes of files and
// directories. A file whose content is "-> target" is a symlink to target.
func writeFiles(t *testing.T, home string, files map[string]string, modes map[string]os.FileMode) {
	t.Helper()
	// t.TempDir creates subtest directories with 0777 &^ umask, which is
	// group-writable under umask 0002; an Include glob matching ".." would
	// then fail the permission check on home itself.
	if err := os.Chmod(home, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, content := range files {
		path := filepath.Join(home, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		content = strings.ReplaceAll(content, "{home}", home)
		if target, ok := strings.CutPrefix(content, "-> "); ok {
			if err := os.Symlink(target, path); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, mode := range modes {
		// Chmod, unlike WriteFile and MkdirAll, isn't limited by the umask.
		if err := os.Chmod(filepath.Join(home, name), mode); err != nil {
			t.Fatal(err)
		}
	}
}

func withHome(s sshconfig.Settings, home string) sshconfig.Settings {
	r := strings.NewReplacer("{home}", home)
	s.HostName = r.Replace(s.HostName)
	s.User = r.Replace(s.User)
	s.IdentityAgent = r.Replace(s.IdentityAgent)
	s.ProxyJump = r.Replace(s.ProxyJump)
	var files []string
	for _, f := range s.IdentityFiles {
		files = append(files, r.Replace(f))
	}
	s.IdentityFiles = files
	if s.StrictHostKeyChecking == "" {
		s.StrictHostKeyChecking = sshconfig.StrictHostKeyAsk
	}
	if s.UserKnownHostsFiles == nil {
		s.UserKnownHostsFiles = []string{
			filepath.Join(home, ".ssh", "known_hosts"),
			filepath.Join(home, ".ssh", "known_hosts2"),
		}
	} else {
		var ukh []string
		for _, f := range s.UserKnownHostsFiles {
			ukh = append(ukh, r.Replace(f))
		}
		s.UserKnownHostsFiles = ukh
	}
	if s.GlobalKnownHostsFiles == nil {
		s.GlobalKnownHostsFiles = []string{
			"/etc/ssh/ssh_known_hosts",
			"/etc/ssh/ssh_known_hosts2",
		}
	}
	return s
}

func TestResolve(t *testing.T) {
	for _, c := range resolveCases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			writeFiles(t, home, c.files, c.modes)
			got, err := sshconfig.Resolve(t.Context(), c.target, sshconfig.Options{
				UserConfig:   filepath.Join(home, ".ssh", "config"),
				SystemConfig: filepath.Join(home, "etc", "ssh", "ssh_config"),
				LocalUser:    "op",
				Home:         home,
			})
			if err != nil {
				t.Fatal(err)
			}
			if want := withHome(c.want, home); !reflect.DeepEqual(got, want) {
				t.Errorf("got  %+v\nwant %+v", got, want)
			}
		})
	}
}

// TestManyWildcardsResolveQuickly checks that Host and Include patterns
// with many stars match in polynomial time: tried split by split, each of
// these takes about 2^20 steps.
func TestManyWildcardsResolveQuickly(t *testing.T) {
	home := t.TempDir()
	stars := strings.Repeat("*", 20)
	long := strings.Repeat("a", 30)
	writeFiles(t, home, map[string]string{
		".ssh/config": "Host " + stars + "b\n  User nope\nInclude {home}/inc/" + stars + "b\n",
		"inc/" + long: "User nope\n",
	}, nil)
	done := make(chan error, 1)
	go func() {
		s, err := sshconfig.Resolve(t.Context(), long, sshconfig.Options{UserConfig: filepath.Join(home, ".ssh", "config"), LocalUser: "op", Home: home})
		if err == nil && s.User != "op" {
			err = fmt.Errorf("got user %q, want op", s.User)
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Resolve took over 5s")
	}
}

// TestResolveMatchesOpenSSH resolves every case of TestResolve as the user
// running the test and compares the result with what ssh -G prints for the
// same config.
func TestResolveMatchesOpenSSH(t *testing.T) {
	if _, err := exec.LookPath("ssh"); err != nil {
		t.Skip("ssh is not installed")
	}
	me, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	v := sshVersion(t)
	for _, c := range resolveCases {
		t.Run(c.name, func(t *testing.T) {
			if c.noSSH != "" {
				t.Skip(c.noSSH)
			}
			if v[0] < c.sshFrom[0] || v[0] == c.sshFrom[0] && v[1] < c.sshFrom[1] {
				t.Skipf("OpenSSH %d.%d doesn't match this", v[0], v[1])
			}
			if c.needsServices {
				if _, err := os.Stat("/etc/services"); err != nil {
					t.Skip("no /etc/services for ssh to resolve service names")
				}
			}
			dir := t.TempDir()
			writeFiles(t, dir, c.files, c.modes)
			config := filepath.Join(dir, ".ssh", "config")
			if _, err := os.Stat(config); err != nil {
				config = os.DevNull
			}
			want := sshG(t, config, c.target, me.HomeDir)
			if config == os.DevNull {
				// /dev/null is writable by anyone, so Resolve would refuse it.
				config = ""
			}
			got, err := sshconfig.Resolve(t.Context(), c.target, sshconfig.Options{
				UserConfig: config,
				LocalUser:  me.Username,
				Home:       me.HomeDir,
			})
			if err != nil {
				t.Fatal(err)
			}
			if c.files[".ssh/config"] == "" || !strings.Contains(c.files[".ssh/config"], "IdentityFile") {
				// OpenSSH versions differ in their default identity files,
				// so ours only have to be among them, in the same order.
				if !isSubsequence(got.IdentityFiles, want.IdentityFiles) {
					t.Errorf("default identity files %q are not among ssh's %q", got.IdentityFiles, want.IdentityFiles)
				}
				got.IdentityFiles, want.IdentityFiles = nil, nil
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got     %+v\nssh -G %+v", got, want)
			}
		})
	}
}

// sshG runs ssh -G and reads back the settings that Resolve resolves. It
// expands "~/" in identity files, which ssh -G prints unexpanded.
func sshG(t *testing.T, config, target, home string) sshconfig.Settings {
	t.Helper()
	out, err := exec.Command("ssh", "-G", "-F", config, target).Output()
	if err != nil {
		t.Fatalf("ssh -G: %v", err)
	}
	return parseSSHG(t, string(out), home)
}

func parseSSHG(t *testing.T, out, home string) sshconfig.Settings {
	t.Helper()
	var s sshconfig.Settings
	var err error
	sc := bufio.NewScanner(strings.NewReader(out))
	for sc.Scan() {
		key, value, _ := strings.Cut(sc.Text(), " ")
		switch key {
		case "hostname":
			s.HostName = value
		case "user":
			s.User = value
		case "port":
			s.Port, err = strconv.Atoi(value)
			if err != nil {
				t.Fatal(err)
			}
		case "identityfile":
			if rest, ok := strings.CutPrefix(value, "~/"); ok {
				value = filepath.Join(home, rest)
			}
			s.IdentityFiles = append(s.IdentityFiles, value)
		case "identitiesonly":
			s.IdentitiesOnly = value == "yes"
		case "identityagent":
			s.IdentityAgent = value
		case "proxyjump":
			s.ProxyJump = value
		case "connecttimeout":
			if value != "none" {
				n, err := strconv.Atoi(value)
				if err != nil {
					t.Fatal(err)
				}
				s.ConnectTimeout = time.Duration(n) * time.Second
			}
		case "hostkeyalias":
			s.HostKeyAlias = value
		case "stricthostkeychecking":
			switch value {
			case "true", "yes":
				s.StrictHostKeyChecking = sshconfig.StrictHostKeyYes
			case "false", "no", "off":
				s.StrictHostKeyChecking = sshconfig.StrictHostKeyNo
			case "ask":
				s.StrictHostKeyChecking = sshconfig.StrictHostKeyAsk
			case "accept-new":
				s.StrictHostKeyChecking = sshconfig.StrictHostKeyAcceptNew
			default:
				t.Fatalf("unexpected ssh -G stricthostkeychecking %q", value)
			}
		case "userknownhostsfile":
			if value != "none" && value != "" {
				s.UserKnownHostsFiles = strings.Split(value, " ")
			}
		case "globalknownhostsfile":
			if value != "none" && value != "" {
				s.GlobalKnownHostsFiles = strings.Split(value, " ")
			}
		}
	}
	return s
}

func isSubsequence(sub, of []string) bool {
	i := 0
	for _, s := range of {
		if i < len(sub) && sub[i] == s {
			i++
		}
	}
	return i == len(sub)
}

// TestExecTokensMatchOpenSSH checks that a Match exec command sees every
// token as ssh -G expands it, by having the command write them to a file.
func TestExecTokensMatchOpenSSH(t *testing.T) {
	if _, err := exec.LookPath("ssh"); err != nil {
		t.Skip("ssh is not installed")
	}
	me, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	const tokens = "C=%C L=%L d=%d h=%h i=%i j=%j k=%k l=%l n=%n p=%p r=%r u=%u"
	configs := map[string]string{
		"nothing set": "Match exec \"echo " + tokens + " > {out}\"\n",
		"everything set": `
HostName %h.Example.com
User deploy
Port 2200
HostKeyAlias alias1
ProxyJump a@first:1,b@[::1]:2
Match exec "echo ` + tokens + ` > {out}"
`,
		"a token in ProxyJump": "ProxyJump a@first:1,%h-jump\nMatch exec \"echo " + tokens + " > {out}\"\n",
	}
	for name, config := range configs {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			tokensSeenBy := func(who string, resolve func(config string)) string {
				out := filepath.Join(dir, who+".out")
				writeFiles(t, dir, map[string]string{who + ".conf": strings.ReplaceAll(config, "{out}", out)}, nil)
				resolve(filepath.Join(dir, who+".conf"))
				seen, err := os.ReadFile(out)
				if err != nil {
					t.Fatal(err)
				}
				return string(seen)
			}
			want := tokensSeenBy("ssh", func(config string) { sshG(t, config, "Web1", me.HomeDir) })
			got := tokensSeenBy("resolve", func(config string) {
				if _, err := sshconfig.Resolve(t.Context(), "Web1", sshconfig.Options{UserConfig: config, LocalUser: me.Username, Home: me.HomeDir}); err != nil {
					t.Fatal(err)
				}
			})
			if got != want {
				t.Errorf("got    %sssh -G %s", got, want)
			}
		})
	}
}

// resolvePort resolves web1 with config as the user config, and returns
// the port.
func resolvePort(t *testing.T, config string) (int, error) {
	t.Helper()
	home := t.TempDir()
	writeFiles(t, home, map[string]string{".ssh/config": config}, nil)
	s, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: filepath.Join(home, ".ssh", "config"), LocalUser: "op", Home: home})
	return s.Port, err
}

func TestExecRunsInTheShellOfSHELL(t *testing.T) {
	dir := t.TempDir()
	args := filepath.Join(dir, "args")
	// The shell records its arguments, one a line, and matches.
	shell := filepath.Join(dir, "shell")
	if err := os.WriteFile(shell, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\" > "+args+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SHELL", shell)
	const command = `test "a  b" != 'c' ; echo $HOME \\`
	port, err := resolvePort(t, "Match exec '"+strings.ReplaceAll(command, `'`, `\'`)+"'\n  Port 2000\n")
	if err != nil {
		t.Fatal(err)
	}
	if port != 2000 {
		t.Errorf("got port %d, want 2000 as the shell exited with status 0", port)
	}
	got, err := os.ReadFile(args)
	if err != nil {
		t.Fatal(err)
	}
	// Splitting the line's arguments takes one of the two backslashes, as
	// in OpenSSH.
	if want := "-c\n" + `test "a  b" != 'c' ; echo $HOME \` + "\n"; string(got) != want {
		t.Errorf("the shell got the arguments\n%swant\n%s", got, want)
	}
}

func TestExecRunsInShWithoutSHELL(t *testing.T) {
	t.Setenv("SHELL", "")
	os.Unsetenv("SHELL")
	port, err := resolvePort(t, "Match exec \"test $0 = /bin/sh\"\n  Port 2000\n")
	if err != nil {
		t.Fatal(err)
	}
	if port != 2000 {
		t.Errorf("got port %d, want 2000 as /bin/sh ran the command", port)
	}
}

// TestExecRefusesAShellItCantRun checks the values of SHELL that ssh -G
// refuses too.
func TestExecRefusesAShellItCantRun(t *testing.T) {
	dir := t.TempDir()
	notExecutable := filepath.Join(dir, "shell")
	if err := os.WriteFile(notExecutable, []byte("#!/bin/sh\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	shells := map[string]string{
		"empty":                     "",
		"a file that doesn't exist": filepath.Join(dir, "none"),
		"a file it may not execute": notExecutable,
		"a name to look up in PATH": "sh",
	}
	for name, shell := range shells {
		t.Run(name, func(t *testing.T) {
			t.Setenv("SHELL", shell)
			const config = "Match exec true\n  Port 2000\n"
			_, err := resolvePort(t, config)
			want := `:1: Match exec "true": `
			if shell == "" {
				want += "SHELL is empty"
			}
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("got error %v, want one with %q", err, want)
			}
			if _, err := exec.LookPath("ssh"); err != nil {
				return
			}
			home := t.TempDir()
			writeFiles(t, home, map[string]string{"config": config}, nil)
			if out, err := exec.Command("ssh", "-G", "-F", filepath.Join(home, "config"), "web1").CombinedOutput(); err == nil {
				t.Errorf("ssh -G accepted the shell:\n%s", out)
			}
		})
	}
}

// TestExecReadsAndWritesDevNull gives the process a standard input, output
// and error of its own, and checks that the command gets none of them.
func TestExecReadsAndWritesDevNull(t *testing.T) {
	dir := t.TempDir()
	streams := []**os.File{&os.Stdin, &os.Stdout, &os.Stderr}
	for i, stream := range streams {
		file, err := os.Create(filepath.Join(dir, strconv.Itoa(i)))
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		was := *stream
		*stream = file
		defer func() { *stream = was }()
	}
	port, err := resolvePort(t, "Match exec \"echo out; echo err >&2; test /dev/stdin -ef /dev/null && test /dev/stdout -ef /dev/null && test /dev/stderr -ef /dev/null\"\n  Port 2000\n")
	if err != nil || port != 2000 {
		t.Errorf("got port %d and error %v, want 2000 as each of the command's streams is /dev/null", port, err)
	}
	for i := range streams {
		got, err := os.ReadFile(filepath.Join(dir, strconv.Itoa(i)))
		if err != nil || len(got) > 0 {
			t.Errorf("the process's stream %d got %q from the command (%v)", i, got, err)
		}
	}
}

// hanging returns a Match exec command that doesn't end: the shell starts
// a sleep, writes the sleep's process ID to the file started and waits for
// it. The sleep is killed when the test ends.
func hanging(t *testing.T, started string) string {
	t.Cleanup(func() {
		if pid := sleepOf(started); pid > 0 {
			syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	return "sleep 600 & echo $! > " + started + ".new; mv " + started + ".new " + started + "; wait"
}

// sleepOf is the process ID in the file a hanging command wrote, or 0
// before it has.
func sleepOf(started string) int {
	data, _ := os.ReadFile(started)
	pid, _ := strconv.Atoi(strings.TrimSpace(string(data)))
	return pid
}

func TestExecEndsWithTheContext(t *testing.T) {
	home := t.TempDir()
	started := filepath.Join(home, "started")
	writeFiles(t, home, map[string]string{".ssh/config": "Match exec \"" + hanging(t, started) + "\"\n"}, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := sshconfig.Resolve(ctx, "web1", sshconfig.Options{UserConfig: filepath.Join(home, ".ssh", "config"), LocalUser: "op", Home: home})
		done <- err
	}()
	for deadline := time.Now().Add(30 * time.Second); sleepOf(started) == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the command didn't start in 30s")
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("got error %v, want context.Canceled", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Resolve still waited for the command 30s after the context ended")
	}
	// A killed sleep would be gone by now.
	time.Sleep(500 * time.Millisecond)
	if err := syscall.Kill(sleepOf(started), 0); err != nil {
		t.Errorf("the sleep the shell started: %v, want it running, as only the shell is killed", err)
	}
}

// TestExecIsNotRunFromAConfigOthersCanWrite checks that a user config ssh
// refuses to read, or a file it includes, doesn't get its command run.
func TestExecIsNotRunFromAConfigOthersCanWrite(t *testing.T) {
	for _, writable := range []string{".ssh/config", ".ssh/included"} {
		t.Run(writable, func(t *testing.T) {
			home := t.TempDir()
			ran := filepath.Join(home, "ran")
			files := map[string]string{
				".ssh/config":   "Include included\n",
				".ssh/included": "Host *\n",
			}
			files[writable] += "Match exec \"touch " + ran + "\"\n"
			writeFiles(t, home, files, map[string]os.FileMode{writable: 0o620})
			_, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: filepath.Join(home, ".ssh", "config"), LocalUser: "op", Home: home})
			if err == nil || !strings.Contains(err.Error(), "bad owner or permissions") {
				t.Errorf("got error %v, want bad owner or permissions", err)
			}
			if _, err := os.Stat(ran); err == nil {
				t.Error("the command of the refused file ran")
			}
		})
	}
}

func TestExecEndsAtTheContextsDeadline(t *testing.T) {
	home := t.TempDir()
	command := hanging(t, filepath.Join(home, "started"))
	writeFiles(t, home, map[string]string{".ssh/config": "Match exec \"" + command + "\"\n"}, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := sshconfig.Resolve(ctx, "web1", sshconfig.Options{UserConfig: filepath.Join(home, ".ssh", "config"), LocalUser: "op", Home: home})
		done <- err
	}()
	select {
	case err := <-done:
		want := home + `/.ssh/config:1: Match exec "` + command + `": context deadline exceeded`
		if !errors.Is(err, context.DeadlineExceeded) || err.Error() != want {
			t.Errorf("got error %v, want %s", err, want)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Resolve still waited for the command 30s after the deadline")
	}
}

func TestExecIsNotRunOnceTheContextHasEnded(t *testing.T) {
	home := t.TempDir()
	ran := filepath.Join(home, "ran")
	writeFiles(t, home, map[string]string{".ssh/config": "Match exec \"touch " + ran + "\"\n"}, nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := sshconfig.Resolve(ctx, "web1", sshconfig.Options{UserConfig: filepath.Join(home, ".ssh", "config"), LocalUser: "op", Home: home})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("got error %v, want context.Canceled", err)
	}
	if _, err := os.Stat(ran); err == nil {
		t.Error("the command ran")
	}
}

// TestExecRunsInThisProcessGroup checks that the command's process group
// is the test's.
func TestExecRunsInThisProcessGroup(t *testing.T) {
	if _, err := exec.LookPath("ps"); err != nil {
		t.Skip("ps is not installed")
	}
	port, err := resolvePort(t, fmt.Sprintf("Match exec \"test $(ps -o pgid= -p $$) -eq %d\"\n  Port 2000\n", syscall.Getpgrp()))
	if err != nil {
		t.Fatal(err)
	}
	if port != 2000 {
		t.Errorf("got port %d, want 2000 as the command's process group is the test's", port)
	}
}

// TestExecJumpHostIsEmptyAfterAProxyCommand runs a command before Resolve
// refuses the ProxyCommand.
func TestExecJumpHostIsEmptyAfterAProxyCommand(t *testing.T) {
	home := t.TempDir()
	empty := filepath.Join(home, "empty")
	writeFiles(t, home, map[string]string{".ssh/config": "ProxyCommand nc %h %p\nProxyJump nope\nMatch exec \"test x%jx = xx && touch " + empty + "\"\n"}, nil)
	_, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: filepath.Join(home, ".ssh", "config"), LocalUser: "op", Home: home})
	if err == nil || !strings.Contains(err.Error(), "ProxyCommand isn't supported") {
		t.Errorf("got error %v, want ProxyCommand isn't supported", err)
	}
	if _, err := os.Stat(empty); err != nil {
		t.Error("%j wasn't empty")
	}
}

// TestExecHashIsTheSHA1OfTheConnection takes %C's expected value from
// sha1sum or shasum.
func TestExecHashIsTheSHA1OfTheConnection(t *testing.T) {
	sha1 := "sha1sum"
	if _, err := exec.LookPath(sha1); err != nil {
		sha1 = "shasum"
		if _, err := exec.LookPath(sha1); err != nil {
			t.Skip("neither sha1sum nor shasum is installed")
		}
	}
	home := t.TempDir()
	writeFiles(t, home, map[string]string{".ssh/config": `
HostName %h.example.com
Port 2200
ProxyJump a@first:1,second
Match exec "test %C = $(printf %%s '%l%h%p%r%j' | ` + sha1 + ` | cut -d' ' -f1)"
  IdentitiesOnly yes
Match exec "test %C = $(printf %%s '%l%h%p%r' | ` + sha1 + ` | cut -d' ' -f1)"
  ConnectTimeout 5
`}, nil)
	s, err := sshconfig.Resolve(t.Context(), "deploy@web1", sshconfig.Options{UserConfig: filepath.Join(home, ".ssh", "config"), LocalUser: "op", Home: home})
	if err != nil {
		t.Fatal(err)
	}
	if !s.IdentitiesOnly || s.ConnectTimeout != 0 {
		t.Errorf("got %+v, want %%C to be the SHA-1 of the local hostname, hostname, port, user and jump host", s)
	}
}

// TestExecShortHostnameEndsAtTheFirstDot runs itself again where it may
// set the hostname, in user and UTS namespaces of its own.
func TestExecShortHostnameEndsAtTheFirstDot(t *testing.T) {
	const hostname = "moo.example.com"
	if os.Getenv("SSHCONFIG_TEST_HOSTNAME") == "" {
		if out, err := exec.Command("unshare", "-r", "--uts", "hostname", hostname).CombinedOutput(); err != nil {
			t.Skipf("can't set a hostname in a namespace: %v: %s", err, out)
		}
		cmd := exec.Command("unshare", "-r", "--uts", "sh", "-c", `hostname "$1" && exec "$0" -test.run '^TestExecShortHostnameEndsAtTheFirstDot$' -test.v`, os.Args[0], hostname)
		cmd.Env = append(os.Environ(), "SSHCONFIG_TEST_HOSTNAME=1")
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.Contains(string(out), "--- PASS: TestExecShortHostnameEndsAtTheFirstDot") {
			t.Fatalf("with the hostname %s: %v\n%s", hostname, err, out)
		}
		return
	}
	if got, err := os.Hostname(); err != nil || got != hostname {
		t.Fatalf("the hostname is %q (%v), want %s", got, err, hostname)
	}
	port, err := resolvePort(t, "Match exec \"test %L/%l = moo/"+hostname+"\"\n  Port 2000\n")
	if err != nil {
		t.Fatal(err)
	}
	if port != 2000 {
		t.Errorf("got port %d, want 2000 as %%L is moo", port)
	}
}

// FuzzExecTarget checks that a target Resolve takes reaches a Match exec
// command as it is, with none of the characters parseTarget refuses, and
// that ssh -G from OpenSSH 10.1 on takes the same targets. The shell is a
// script that records the command and runs none of it.
func FuzzExecTarget(f *testing.F) {
	for _, target := range []string{"web1", "bob@web1", "a b*@web1", "a\ntouch x\n#@web1", "a$b@web1", "a\\b@web1", "a@b@[::1]", "x@web1\t", "`id`@web1", "a\x7f@web1"} {
		f.Add(target)
	}
	f.Fuzz(func(t *testing.T, target string) {
		home := t.TempDir()
		recorded := filepath.Join(home, "recorded")
		shell := filepath.Join(home, "shell")
		if err := os.WriteFile(shell, []byte("#!/bin/sh\nprintf %s \"$2\" > "+recorded+"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
		t.Setenv("SHELL", shell)
		writeFiles(t, home, map[string]string{".ssh/config": "Match exec \"probe %r %n %h\"\n"}, nil)
		_, err := sshconfig.Resolve(t.Context(), target, sshconfig.Options{UserConfig: filepath.Join(home, ".ssh", "config"), LocalUser: "op", Home: home})
		// ssh takes an empty host, a NUL ends its argument, and it reads
		// ssh:// as a URL.
		comparable := !strings.HasSuffix(target, "@") && target != "" && !strings.Contains(target, "\x00") && !strings.HasPrefix(target, "ssh://") && len(target) < 4096
		if _, lookErr := exec.LookPath("ssh"); lookErr == nil && comparable {
			if v := sshVersion(t); v[0] > 10 || v[0] == 10 && v[1] >= 1 {
				out, sshErr := exec.Command("ssh", "-G", "-F", os.DevNull, "--", target).CombinedOutput()
				if (err == nil) != (sshErr == nil) {
					t.Errorf("Resolve gave the target %q the error %v, and ssh -G %v: %s", target, err, sshErr, out)
				}
			}
		}
		if err != nil {
			if _, statErr := os.Stat(recorded); statErr == nil {
				t.Errorf("Resolve refused %q with %v after running the command", target, err)
			}
			return
		}
		user, host := "op", target
		if i := strings.LastIndex(target, "@"); i >= 0 {
			user, host = target[:i], target[i+1:]
		}
		got, err := os.ReadFile(recorded)
		if err != nil {
			t.Fatal(err)
		}
		if want := "probe " + user + " " + host + " " + host; string(got) != want {
			t.Errorf("the shell got %q for the target %q, want %q", got, target, want)
		}
		for _, c := range got {
			if strings.IndexByte("'`\";&<>|(){}$\\", c) >= 0 || c < 0x20 || c == 0x7f {
				t.Fatalf("the target %q put the character %q into the shell's command %q", target, c, got)
			}
		}
	})
}

// FuzzMatchExec checks that the shell's exit status alone decides whether
// a Match exec matches, whatever its command, that negating it gives the
// opposite, and that an error names the line. The shell is true or false,
// which run none of the command.
func FuzzMatchExec(f *testing.F) {
	shells := map[bool]string{}
	for status, name := range map[bool]string{true: "true", false: "false"} {
		path, err := exec.LookPath(name)
		if err != nil {
			f.Skip(err)
		}
		shells[status] = path
	}
	for _, command := range []string{"true", "kill -9 $$", "test %h = web1", "test %z", "echo %", "#true", "", "a 'b' \"c\" \\", "${HOME}", "x=y"} {
		f.Add(command, true)
		f.Add(command, false)
	}
	f.Fuzz(func(t *testing.T, command string, status bool) {
		if strings.ContainsAny(command, "\n\r") || strings.Contains(command, "{home}") {
			t.Skip("a newline ends the line, and writeFiles replaces {home}")
		}
		t.Setenv("SHELL", shells[status])
		quoted := `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(command) + `"`
		home := t.TempDir()
		resolve := func(criterion string) (int, error) {
			if os.Getenv("SHELL") != shells[status] {
				t.Fatal("SHELL isn't the shell that runs nothing")
			}
			writeFiles(t, home, map[string]string{".ssh/config": "Match " + criterion + " " + quoted + "\n  Port 2000\n"}, nil)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			s, err := sshconfig.Resolve(ctx, "web1", sshconfig.Options{UserConfig: filepath.Join(home, ".ssh", "config"), LocalUser: "op", Home: home})
			if err != nil {
				at := filepath.Join(home, ".ssh", "config") + ":1: "
				if !strings.HasPrefix(err.Error(), at) {
					t.Errorf("the error %q doesn't start with %s", err, at)
				}
				return 0, errors.New(strings.TrimPrefix(err.Error(), at))
			}
			return s.Port, nil
		}
		port, err := resolve("exec")
		negatedPort, negatedErr := resolve("!exec")
		if err != nil || negatedErr != nil {
			if err == nil || negatedErr == nil || err.Error() != negatedErr.Error() {
				t.Errorf("exec gave the error %v and !exec %v, want the same", err, negatedErr)
			}
			return
		}
		if matched := port == 2000; matched != status {
			t.Errorf("exec %s: matched is %v with the shell's status %v", quoted, matched, status)
		}
		if matched := negatedPort == 2000; matched == status {
			t.Errorf("!exec %s: matched is %v with the shell's status %v", quoted, matched, status)
		}
	})
}

// words joins the words that data's bytes pick, with spaces between.
func words(data []byte, from []string) string {
	var picked []string
	for _, b := range data {
		picked = append(picked, from[int(b)%len(from)])
	}
	return strings.Join(picked, " ")
}

// FuzzMatchCriteria checks that Resolve and ssh -G agree on Match lines
// made of the words below: both refuse the line, or both resolve to the
// same port. A command of the lines is one of those words.
func FuzzMatchCriteria(f *testing.F) {
	if _, err := exec.LookPath("ssh"); err != nil {
		f.Skip("ssh is not installed")
	}
	from := []string{
		"host", "!host", "Host", "originalhost", "user", "!user", "exec", "!exec", "EXEC", "all", "!all", "ALL",
		"web1", "db1", "web?,!db1", "true", "false", `"true"`, `"#c"`, `"#"`, "#", "host=web1", "host=", "exec=true", "exec=false", "!exec=false", "=",
		"all=web1", "!all=",
	}
	if v := sshVersion(f); v[0] < 10 {
		f.Skipf("OpenSSH %d.%d splits a Match line otherwise", v[0], v[1])
	}
	index := func(word string) byte { return byte(slices.Index(from, word)) }
	for _, line := range [][]string{
		{"host", "web1"}, {"exec", "true"}, {"all"}, {`"#c"`}, {"all", `"#c"`}, {"host", "web1", "user", "web1", "all"},
		{"host", "db1", "exec", "true"}, {"!exec", "false", "#", "all"}, {"host=web1", "all", `"#"`, "false"}, {"exec"}, {"exec", `"#c"`},
		{"all=web1"}, {"host", "db1", "!all="},
	} {
		var data []byte
		for _, word := range line {
			data = append(data, index(word))
		}
		f.Add(data)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 || len(data) > 8 {
			t.Skip()
		}
		home := t.TempDir()
		config := filepath.Join(home, "config")
		writeFiles(t, home, map[string]string{"config": "Match " + words(data, from) + "\n  Port 2000\n"}, nil)
		s, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: config, LocalUser: "web1", Home: home})
		out, sshErr := exec.Command("ssh", "-G", "-F", config, "-l", "web1", "web1").CombinedOutput()
		if (err == nil) != (sshErr == nil) {
			t.Fatalf("Match %s: Resolve gave the error %v, and ssh -G %v: %s", words(data, from), err, sshErr, out)
		}
		if err == nil && strings.Contains(string(out), "\nport 2000\n") != (s.Port == 2000) {
			t.Errorf("Match %s: Resolve gave port %d, and ssh -G:\n%s", words(data, from), s.Port, out)
		}
	})
}

// FuzzExecJumpHost checks that Resolve and ssh -G put the same %j into a
// Match exec command, for a ProxyJump made of the pieces below that both
// take. The shell is a script that records the command and runs none of
// it.
func FuzzExecJumpHost(f *testing.F) {
	if _, err := exec.LookPath("ssh"); err != nil {
		f.Skip("ssh is not installed")
	}
	from := []string{"a", "jump", "none", "NONE", "@", ":", ",", "[", "]", "22", "::1", "%h", "%%", ".", "-", "u@", ":22", "[::1]"}
	for _, jump := range [][]byte{{1}, {15, 1, 16}, {0, 6, 2}, {15, 3, 16}, {17, 16}, {1, 6, 11, 14, 1}, {2}, {7, 2, 8}} {
		f.Add(jump)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 || len(data) > 8 {
			t.Skip()
		}
		jump := strings.ReplaceAll(words(data, from), " ", "")
		home := t.TempDir()
		shell := filepath.Join(home, "shell")
		if err := os.WriteFile(shell, []byte("#!/bin/sh\nprintf %s \"$2\" > \"$RECORDED\"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
		t.Setenv("SHELL", shell)
		config := filepath.Join(home, "config")
		writeFiles(t, home, map[string]string{"config": "ProxyJump " + jump + "\nMatch exec \"j=%j\"\n"}, nil)
		t.Setenv("RECORDED", filepath.Join(home, "resolve"))
		_, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: config, LocalUser: "op", Home: home})
		t.Setenv("RECORDED", filepath.Join(home, "ssh"))
		if sshErr := exec.Command("ssh", "-G", "-F", config, "web1").Run(); err != nil || sshErr != nil {
			return
		}
		got, _ := os.ReadFile(filepath.Join(home, "resolve"))
		want, _ := os.ReadFile(filepath.Join(home, "ssh"))
		if string(got) != string(want) || len(got) == 0 {
			t.Errorf("ProxyJump %s: the command is %q, and ssh -G's %q", jump, got, want)
		}
	})
}
