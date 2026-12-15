package sshconfig_test

import (
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/sshconfig"
)

func TestOptionsPortAppliesBeforeResolution(t *testing.T) {
	home := t.TempDir()
	execPort := filepath.Join(home, "exec-port")
	writeFiles(t, home, map[string]string{
		".ssh/config": `
Host web1
  Port 3333
  IdentityFile {home}/keys/id_%p
  IdentityAgent {home}/agent_%p.sock
  ProxyJump jump-%p
Match exec "printf %%s %p > ` + execPort + `"
  User matched
`,
	}, nil)

	s, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{
		UserConfig: filepath.Join(home, ".ssh", "config"),
		LocalUser:  "op",
		Home:       home,
		Port:       2222,
	})
	if err != nil {
		t.Fatal(err)
	}
	if s.Port != 2222 {
		t.Errorf("Port = %d, want 2222", s.Port)
	}
	if s.User != "matched" {
		t.Errorf("User = %q, want matched", s.User)
	}
	if got, want := s.IdentityFiles, []string{filepath.Join(home, "keys", "id_2222")}; len(got) != 1 || got[0] != want[0] {
		t.Errorf("IdentityFiles = %q, want %q", got, want)
	}
	if got, want := s.IdentityAgent, filepath.Join(home, "agent_2222.sock"); got != want {
		t.Errorf("IdentityAgent = %q, want %q", got, want)
	}
	if got, want := s.ProxyJump, "jump-2222"; got != want {
		t.Errorf("ProxyJump = %q, want %q", got, want)
	}
	seen, err := os.ReadFile(execPort)
	if err != nil {
		t.Fatal(err)
	}
	if string(seen) != "2222" {
		t.Errorf("Match exec saw %%p = %q, want 2222", seen)
	}
}

func TestOptionsPortRejectsOutOfRange(t *testing.T) {
	for _, port := range []int{-1, 65536} {
		_, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{
			LocalUser: "op",
			Home:      t.TempDir(),
			Port:      port,
		})
		if err == nil {
			t.Errorf("Port %d: expected error, got nil", port)
		}
	}
	for _, port := range []int{1, 65535} {
		s, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{
			LocalUser: "op",
			Home:      t.TempDir(),
			Port:      port,
		})
		if err != nil {
			t.Fatalf("Port %d: unexpected error: %v", port, err)
		}
		if s.Port != port {
			t.Errorf("Port %d: got %d", port, s.Port)
		}
	}
}

func TestHostKeyAliasLowercasedOnSettingsAndRawInMatchExec(t *testing.T) {
	home := t.TempDir()
	execK := filepath.Join(home, "exec-k")
	writeFiles(t, home, map[string]string{
		".ssh/config": `
Host web1
  HostKeyAlias MyAlias.EXAMPLE
  HostKeyAlias Ignored.EXAMPLE
Match exec "printf %%s %k > ` + execK + `"
  User matched
`,
	}, nil)

	s, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{
		UserConfig: filepath.Join(home, ".ssh", "config"),
		LocalUser:  "op",
		Home:       home,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := s.HostKeyAlias, "myalias.example"; got != want {
		t.Errorf("HostKeyAlias = %q, want %q", got, want)
	}
	seen, err := os.ReadFile(execK)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(seen), "MyAlias.EXAMPLE"; got != want {
		t.Errorf("Match exec %%k = %q, want %q", got, want)
	}

	if _, err := exec.LookPath("ssh"); err == nil {
		sshExecK := filepath.Join(home, "ssh-exec-k")
		cfg := filepath.Join(home, "ssh.conf")
		writeFiles(t, home, map[string]string{
			"ssh.conf": "Host web1\n  HostKeyAlias MyAlias.EXAMPLE\nMatch exec \"printf %%s %k > " + sshExecK + "\"\n",
		}, nil)
		out, err := exec.Command("ssh", "-G", "-F", cfg, "web1").Output()
		if err != nil {
			t.Fatalf("ssh -G: %v", err)
		}
		if !strings.Contains(string(out), "\nhostkeyalias myalias.example\n") {
			t.Errorf("ssh -G output missing lowercased hostkeyalias:\n%s", out)
		}
		sshSeen, err := os.ReadFile(sshExecK)
		if err != nil {
			t.Fatal(err)
		}
		if string(sshSeen) != string(seen) {
			t.Errorf("Match exec %%k = %q, ssh -G saw %q", seen, sshSeen)
		}
	}
}

func TestOptionsPortMatchesOpenSSH(t *testing.T) {
	if _, err := exec.LookPath("ssh"); err != nil {
		t.Skip("ssh is not installed")
	}
	me, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	cfg := filepath.Join(home, ".ssh", "config")
	writeFiles(t, home, map[string]string{
		".ssh/config": "Host web1\n  Port 3333\n  IdentityFile {home}/id_%p\n",
	}, nil)
	port := 2222
	out, err := exec.Command("ssh", "-G", "-F", cfg, "-p", strconv.Itoa(port), "web1").Output()
	if err != nil {
		t.Fatalf("ssh -G: %v", err)
	}
	s, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{
		UserConfig: cfg,
		LocalUser:  me.Username,
		Home:       me.HomeDir,
		Port:       port,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "\nport 2222\n") || s.Port != 2222 {
		t.Errorf("Resolve port=%d, ssh -G:\n%s", s.Port, out)
	}
	if len(s.IdentityFiles) != 1 || s.IdentityFiles[0] != filepath.Join(home, "id_2222") {
		t.Errorf("IdentityFiles = %q, want %s", s.IdentityFiles, filepath.Join(home, "id_2222"))
	}
}

func TestStrictHostKeyChecking(t *testing.T) {
	cases := []struct {
		name   string
		config string
		want   sshconfig.StrictHostKeyChecking
	}{
		{"default is ask", "", sshconfig.StrictHostKeyAsk},
		{"yes", "StrictHostKeyChecking yes\n", sshconfig.StrictHostKeyYes},
		{"TRUE", "StrictHostKeyChecking TRUE\n", sshconfig.StrictHostKeyYes},
		{"no", "StrictHostKeyChecking no\n", sshconfig.StrictHostKeyNo},
		{"False", "StrictHostKeyChecking False\n", sshconfig.StrictHostKeyNo},
		{"OFF", "StrictHostKeyChecking OFF\n", sshconfig.StrictHostKeyNo},
		{"Ask", "StrictHostKeyChecking Ask\n", sshconfig.StrictHostKeyAsk},
		{"ACCEPT-NEW", "StrictHostKeyChecking ACCEPT-NEW\n", sshconfig.StrictHostKeyAcceptNew},
		{"first wins", "Host web1\n  StrictHostKeyChecking no\nHost *\n  StrictHostKeyChecking yes\n", sshconfig.StrictHostKeyNo},
		{"non-matching skipped", "Host other\n  StrictHostKeyChecking no\nHost web1\n  StrictHostKeyChecking yes\n", sshconfig.StrictHostKeyYes},
	}
	hasSSH := false
	if _, err := exec.LookPath("ssh"); err == nil {
		hasSSH = true
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			cfg := filepath.Join(home, ".ssh", "config")
			if c.config != "" {
				writeFiles(t, home, map[string]string{".ssh/config": c.config}, nil)
			}
			opts := sshconfig.Options{LocalUser: "op", Home: home}
			if c.config != "" {
				opts.UserConfig = cfg
			}
			s, err := sshconfig.Resolve(t.Context(), "web1", opts)
			if err != nil {
				t.Fatal(err)
			}
			if s.StrictHostKeyChecking != c.want {
				t.Errorf("StrictHostKeyChecking = %q, want %q", s.StrictHostKeyChecking, c.want)
			}
			if hasSSH {
				sshCfg := cfg
				if c.config == "" {
					sshCfg = os.DevNull
				}
				got := sshG(t, sshCfg, "web1", home)
				if got.StrictHostKeyChecking != s.StrictHostKeyChecking {
					t.Errorf("Resolve = %q, ssh -G = %q", s.StrictHostKeyChecking, got.StrictHostKeyChecking)
				}
			}
		})
	}
}

func TestStrictHostKeyCheckingErrors(t *testing.T) {
	cases := []struct {
		name    string
		config  string
		wantErr string
	}{
		{"invalid value", "StrictHostKeyChecking maybe\n", ":1: bad StrictHostKeyChecking value \"maybe\""},
		{"invalid value in non-matching block", "Host other\n  StrictHostKeyChecking maybe\n", ":2: bad StrictHostKeyChecking value \"maybe\""},
		{"extra argument", "StrictHostKeyChecking yes no\n", ":1: keyword stricthostkeychecking has extra arguments at end of line"},
	}
	hasSSH := false
	if _, err := exec.LookPath("ssh"); err == nil {
		hasSSH = true
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			cfg := filepath.Join(home, ".ssh", "config")
			writeFiles(t, home, map[string]string{".ssh/config": c.config}, nil)
			_, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: cfg, LocalUser: "op", Home: home})
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Fatalf("got error %v, want one containing %q", err, c.wantErr)
			}
			if hasSSH {
				if out, sshErr := exec.Command("ssh", "-G", "-F", cfg, "web1").CombinedOutput(); sshErr == nil {
					t.Errorf("ssh -G accepted config:\n%s", out)
				}
			}
		})
	}
}

func TestGlobalKnownHostsFile(t *testing.T) {
	home := t.TempDir()
	cases := []struct {
		name        string
		config      string
		defaultGlob []string
		want        []string
		noSSH       bool
	}{
		{
			name: "defaults when unset",
			want: []string{"/etc/ssh/ssh_known_hosts", "/etc/ssh/ssh_known_hosts2"},
		},
		{
			name:        "Options override empty disables defaults",
			defaultGlob: []string{},
			want:        nil,
			noSSH:       true,
		},
		{
			name:        "Options override custom paths",
			defaultGlob: []string{"/custom/kh1", "/custom/kh2"},
			want:        []string{"/custom/kh1", "/custom/kh2"},
			noSSH:       true,
		},
		{
			name:        "config overrides Options default",
			config:      "GlobalKnownHostsFile /cfg/kh\n",
			defaultGlob: []string{},
			want:        []string{"/cfg/kh"},
		},
		{
			name:   "multi-arg and quoted spaces without expansion",
			config: "GlobalKnownHostsFile ~/raw /etc/%h \"/etc/my dir/${HOME}\"\n",
			want:   []string{"~/raw", "/etc/%h", "/etc/my dir/${HOME}"},
			noSSH:  true,
		},
		{
			name:   "no tilde or token expansion matches ssh -G",
			config: "GlobalKnownHostsFile ~/raw /etc/%h\n",
			want:   []string{"~/raw", "/etc/%h"},
		},
		{
			name:   "first wins",
			config: "GlobalKnownHostsFile /first/a /first/b\nGlobalKnownHostsFile /second/c\n",
			want:   []string{"/first/a", "/first/b"},
		},
		{
			name:   "none case-insensitive wins over later",
			config: "GlobalKnownHostsFile NONE\nGlobalKnownHostsFile /second/c\n",
			want:   nil,
		},
	}
	hasSSH := false
	if _, err := exec.LookPath("ssh"); err == nil {
		hasSSH = true
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := filepath.Join(dir, ".ssh", "config")
			opts := sshconfig.Options{
				LocalUser:                    "op",
				Home:                         home,
				DefaultGlobalKnownHostsFiles: c.defaultGlob,
			}
			if c.config != "" {
				writeFiles(t, dir, map[string]string{".ssh/config": c.config}, nil)
				opts.UserConfig = cfg
			}
			s, err := sshconfig.Resolve(t.Context(), "web1", opts)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(s.GlobalKnownHostsFiles, c.want) {
				t.Errorf("GlobalKnownHostsFiles = %#v, want %#v", s.GlobalKnownHostsFiles, c.want)
			}
			if hasSSH && !c.noSSH {
				sshCfg := cfg
				if c.config == "" {
					sshCfg = os.DevNull
				}
				got := sshG(t, sshCfg, "web1", home)
				if !slices.Equal(got.GlobalKnownHostsFiles, s.GlobalKnownHostsFiles) {
					t.Errorf("Resolve = %#v, ssh -G = %#v", s.GlobalKnownHostsFiles, got.GlobalKnownHostsFiles)
				}
			}
		})
	}
}

func TestUserKnownHostsFile(t *testing.T) {
	cases := []struct {
		name   string
		target string
		port   int
		config string
		want   []string
		noSSH  bool
	}{
		{
			name:   "defaults when unset",
			target: "web1",
			want:   []string{"{home}/.ssh/known_hosts", "{home}/.ssh/known_hosts2"},
		},
		{
			name:   "first wins and multi-arg",
			target: "web1",
			config: "UserKnownHostsFile /tmp/a /tmp/b\nUserKnownHostsFile /tmp/c\n",
			want:   []string{"/tmp/a", "/tmp/b"},
		},
		{
			name:   "quoted path with spaces",
			target: "web1",
			config: "UserKnownHostsFile \"{home}/my dir/kh\" ~/second\n",
			want:   []string{"{home}/my dir/kh", "{home}/second"},
			noSSH:  true,
		},
		{
			name:   "none case-insensitive wins over later",
			target: "web1",
			config: "UserKnownHostsFile NoNe\nUserKnownHostsFile /tmp/c\n",
			want:   nil,
		},
		{
			name:   "tilde and percent tokens with alias and hop port",
			target: "Web1",
			port:   2222,
			config: `
Host Web1
  HostName Target.EXAMPLE
  HostKeyAlias MyAlias.EXAMPLE
  User deploy
  ProxyJump u1@j1:1,u2@j2:2
  UserKnownHostsFile ~/.ssh/kh_%%_%h_%k_%n_%p_%r_%u_%j
`,
			want: []string{"{home}/.ssh/kh_%_target.example_myalias.example_Web1_2222_deploy_op_j2"},
		},
		{
			name:   "percent k without HostKeyAlias uses original host",
			target: "Web1",
			config: `
Host Web1
  HostName Target.EXAMPLE
  UserKnownHostsFile /tmp/%k_%h_%n
`,
			want: []string{"/tmp/Web1_target.example_Web1"},
		},
	}
	hasSSH := false
	if _, err := exec.LookPath("ssh"); err == nil {
		hasSSH = true
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			cfg := filepath.Join(home, ".ssh", "config")
			opts := sshconfig.Options{LocalUser: "op", Home: home, Port: c.port}
			if c.config != "" {
				writeFiles(t, home, map[string]string{".ssh/config": c.config}, nil)
				opts.UserConfig = cfg
			}
			s, err := sshconfig.Resolve(t.Context(), c.target, opts)
			if err != nil {
				t.Fatal(err)
			}
			want := replaceHome(c.want, home)
			if !slices.Equal(s.UserKnownHostsFiles, want) {
				t.Errorf("UserKnownHostsFiles = %#v, want %#v", s.UserKnownHostsFiles, want)
			}
			if hasSSH && !c.noSSH {
				me, err := user.Current()
				if err != nil {
					t.Fatal(err)
				}
				sshCfg := cfg
				if c.config == "" {
					sshCfg = os.DevNull
				}
				sshOpts := sshconfig.Options{LocalUser: me.Username, Home: me.HomeDir, Port: c.port}
				if c.config != "" {
					sshOpts.UserConfig = cfg
				}
				sMe, err := sshconfig.Resolve(t.Context(), c.target, sshOpts)
				if err != nil {
					t.Fatal(err)
				}
				var args []string
				args = append(args, "-G", "-F", sshCfg)
				if c.port > 0 {
					args = append(args, "-p", strconv.Itoa(c.port))
				}
				args = append(args, c.target)
				out, err := exec.Command("ssh", args...).Output()
				if err != nil {
					t.Fatalf("ssh -G: %v", err)
				}
				gotSSH := parseSSHG(t, string(out), me.HomeDir)
				if !slices.Equal(sMe.UserKnownHostsFiles, gotSSH.UserKnownHostsFiles) {
					t.Errorf("Resolve = %#v, ssh -G = %#v", sMe.UserKnownHostsFiles, gotSSH.UserKnownHostsFiles)
				}
			}
		})
	}
}

func TestUserKnownHostsAllTokensMatchOpenSSH(t *testing.T) {
	if _, err := exec.LookPath("ssh"); err != nil {
		t.Skip("ssh is not installed")
	}
	me, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	cfg := filepath.Join(home, ".ssh", "config")
	writeFiles(t, home, map[string]string{
		".ssh/config": `
Host Web1
  HostName Target.Example.COM
  HostKeyAlias MyAlias.EXAMPLE
  User deploy
  Port 2222
  ProxyJump a@first:1,b@second:2
  UserKnownHostsFile /tmp/%%_%C_%d_%h_%i_%j_%k_%L_%l_%n_%p_%r_%u
`,
	}, nil)
	s, err := sshconfig.Resolve(t.Context(), "Web1", sshconfig.Options{
		UserConfig: cfg,
		LocalUser:  me.Username,
		Home:       me.HomeDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	want := sshG(t, cfg, "Web1", me.HomeDir)
	if !slices.Equal(s.UserKnownHostsFiles, want.UserKnownHostsFiles) {
		t.Errorf("got    %#v\nssh -G %#v", s.UserKnownHostsFiles, want.UserKnownHostsFiles)
	}
}

func TestKnownHostsFileErrors(t *testing.T) {
	cases := []struct {
		name       string
		config     string
		wantErr    string
		sshAccepts bool
	}{
		{"UserKnownHostsFile none mixed", "UserKnownHostsFile none /tmp/a\n", `:1: UserKnownHostsFile "none" must appear alone`, false},
		{"UserKnownHostsFile none mixed non-matching", "Host other\n  UserKnownHostsFile /tmp/a NONE\n", `:2: UserKnownHostsFile "none" must appear alone`, false},
		{"GlobalKnownHostsFile none mixed", "GlobalKnownHostsFile none /tmp/a\n", `:1: GlobalKnownHostsFile "none" must appear alone`, false},
		{"GlobalKnownHostsFile none mixed non-matching", "Host other\n  GlobalKnownHostsFile /tmp/a none\n", `:2: GlobalKnownHostsFile "none" must appear alone`, false},
		{"UserKnownHostsFile env var refused", "UserKnownHostsFile ${HOME}/kh\n", `:1: UserKnownHostsFile uses an environment variable, which isn't supported`, true},
		{"UserKnownHostsFile unknown token", "UserKnownHostsFile /tmp/%z\n", `:1: UserKnownHostsFile has an unknown token %z`, false},
	}
	hasSSH := false
	if _, err := exec.LookPath("ssh"); err == nil {
		hasSSH = true
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			cfg := filepath.Join(home, ".ssh", "config")
			writeFiles(t, home, map[string]string{".ssh/config": c.config}, nil)
			_, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: cfg, LocalUser: "op", Home: home})
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Fatalf("got error %v, want one containing %q", err, c.wantErr)
			}
			if hasSSH && !c.sshAccepts {
				if out, sshErr := exec.Command("ssh", "-G", "-F", cfg, "web1").CombinedOutput(); sshErr == nil {
					t.Errorf("ssh -G accepted config:\n%s", out)
				}
			}
		})
	}
}

func replaceHome(in []string, home string) []string {
	if in == nil {
		return nil
	}
	out := make([]string, len(in))
	for i, s := range in {
		out[i] = strings.ReplaceAll(s, "{home}", home)
	}
	return out
}

// FuzzKnownHostsDirectives checks that Resolve and ssh -G agree on configs
// combining UserKnownHostsFile, GlobalKnownHostsFile, StrictHostKeyChecking,
// HostKeyAlias, and explicit port overrides.
func FuzzKnownHostsDirectives(f *testing.F) {
	if _, err := exec.LookPath("ssh"); err != nil {
		f.Skip("ssh is not installed")
	}
	me, err := user.Current()
	if err != nil {
		f.Fatal(err)
	}
	lines := []string{
		"Host web1",
		"Host Web1",
		"Host other",
		"Host *",
		"Match host web*",
		"HostName Target.Example.COM",
		"User deploy",
		"Port 2200",
		"ProxyJump first,second",
		"ProxyJump first,none",
		"HostKeyAlias MyAlias.EXAMPLE",
		"HostKeyAlias Other.Alias",
		"StrictHostKeyChecking yes",
		"StrictHostKeyChecking true",
		"StrictHostKeyChecking no",
		"StrictHostKeyChecking false",
		"StrictHostKeyChecking off",
		"StrictHostKeyChecking ask",
		"StrictHostKeyChecking accept-new",
		"StrictHostKeyChecking bogus",
		"UserKnownHostsFile none",
		"UserKnownHostsFile NONE",
		"UserKnownHostsFile none /tmp/a",
		"UserKnownHostsFile /tmp/a /tmp/b",
		"UserKnownHostsFile ~/.ssh/kh_%h_%k_%p_%n",
		"UserKnownHostsFile /tmp/%C_%r_%u_%j",
		"UserKnownHostsFile /tmp/%z",
		"UserKnownHostsFile # comment",
		"GlobalKnownHostsFile none",
		"GlobalKnownHostsFile /tmp/g1 /tmp/g2",
		"GlobalKnownHostsFile ~/raw /etc/%h",
		"GlobalKnownHostsFile /tmp/g1 none",
		"GlobalKnownHostsFile # comment",
	}
	for _, seed := range [][]byte{
		{0, 10, 12, 24, 29},
		{2, 19, 0, 14},
		{0, 20, 23, 28, 29},
		{2, 22, 0, 24},
		{0, 5, 6, 7, 9, 10, 25, 30},
		{0, 26},
		{2, 31},
		{0, 27, 23},
		{0, 32, 29},
	} {
		f.Add(seed, uint16(0), "web1")
		f.Add(seed, uint16(2222), "Web1")
	}
	f.Fuzz(func(t *testing.T, data []byte, portRaw uint16, target string) {
		if len(data) == 0 || len(data) > 8 {
			t.Skip()
		}
		if target != "web1" && target != "Web1" {
			target = "web1"
		}
		var b strings.Builder
		for _, idx := range data {
			b.WriteString(lines[int(idx)%len(lines)])
			b.WriteByte('\n')
		}
		port := 0
		if portRaw%3 == 1 {
			port = 22
		} else if portRaw%3 == 2 {
			port = int(portRaw%60000) + 1024
		}
		home := t.TempDir()
		cfg := filepath.Join(home, "config")
		writeFiles(t, home, map[string]string{"config": b.String()}, nil)
		got, err := sshconfig.Resolve(t.Context(), target, sshconfig.Options{
			UserConfig: cfg,
			LocalUser:  me.Username,
			Home:       me.HomeDir,
			Port:       port,
		})
		args := []string{"-G", "-F", cfg}
		if port > 0 {
			args = append(args, "-p", strconv.Itoa(port))
		}
		args = append(args, target)
		out, sshErr := exec.Command("ssh", args...).CombinedOutput()
		if (err == nil) != (sshErr == nil) {
			t.Fatalf("port=%d config:\n%s\nResolve err=%v, ssh -G err=%v:\n%s", port, b.String(), err, sshErr, out)
		}
		if err != nil {
			return
		}
		want := parseSSHG(t, string(out), me.HomeDir)
		if got.HostKeyAlias != want.HostKeyAlias ||
			got.StrictHostKeyChecking != want.StrictHostKeyChecking ||
			!slices.Equal(got.UserKnownHostsFiles, want.UserKnownHostsFiles) ||
			!slices.Equal(got.GlobalKnownHostsFiles, want.GlobalKnownHostsFiles) ||
			got.Port != want.Port {
			t.Errorf("port=%d config:\n%s\ngot  %+v\nwant %+v", port, b.String(), got, want)
		}
	})
}

func TestKnownHostsDirectivesEdgeCasesAndParity(t *testing.T) {
	hasSSH := false
	if _, err := exec.LookPath("ssh"); err == nil {
		hasSSH = true
	}

	t.Run("32-entry cap matches OpenSSH", func(t *testing.T) {
		paths32 := make([]string, 32)
		for i := range paths32 {
			paths32[i] = "/tmp/kh" + strconv.Itoa(i)
		}
		paths33 := append(slices.Clone(paths32), "/tmp/kh32")

		home := t.TempDir()
		cfg32 := filepath.Join(home, "c32")
		writeFiles(t, home, map[string]string{"c32": "UserKnownHostsFile " + strings.Join(paths32, " ") + "\n"}, nil)
		s, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: cfg32, LocalUser: "op", Home: home})
		if err != nil {
			t.Fatalf("32 entries failed: %v", err)
		}
		if !slices.Equal(s.UserKnownHostsFiles, paths32) {
			t.Errorf("got %d entries, want 32", len(s.UserKnownHostsFiles))
		}

		cfg33 := filepath.Join(home, "c33")
		writeFiles(t, home, map[string]string{"c33": "UserKnownHostsFile " + strings.Join(paths33, " ") + "\n"}, nil)
		if _, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: cfg33, LocalUser: "op", Home: home}); err == nil {
			t.Errorf("33 active UserKnownHostsFile entries succeeded, want error")
		}

		cfg33NonMatch := filepath.Join(home, "c33nm")
		writeFiles(t, home, map[string]string{"c33nm": "Host other\n  GlobalKnownHostsFile " + strings.Join(paths33, " ") + "\n"}, nil)
		if _, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: cfg33NonMatch, LocalUser: "op", Home: home}); err != nil {
			t.Errorf("33 non-matching GlobalKnownHostsFile entries failed: %v", err)
		}
	})

	t.Run("tilde expansion does not re-scan Home containing percent or env syntax", func(t *testing.T) {
		for _, suffix := range []string{"home%h", "home%z", "home${HOME}"} {
			base := t.TempDir()
			home := filepath.Join(base, suffix)
			if err := os.MkdirAll(home, 0o700); err != nil {
				t.Fatal(err)
			}
			cfg := filepath.Join(home, ".ssh", "config")
			writeFiles(t, home, map[string]string{".ssh/config": "UserKnownHostsFile ~/.ssh/known_hosts\n"}, nil)
			s, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: cfg, LocalUser: "op", Home: home})
			if err != nil {
				t.Fatalf("Home=%q: unexpected error: %v", home, err)
			}
			want := []string{filepath.Join(home, ".ssh", "known_hosts")}
			if !slices.Equal(s.UserKnownHostsFiles, want) {
				t.Errorf("Home=%q: got %q, want %q", home, s.UserKnownHostsFiles, want)
			}
		}
	})

	t.Run("ProxyJump hop literally named none expands in UserKnownHostsFile matching OpenSSH", func(t *testing.T) {
		home := t.TempDir()
		cfg := filepath.Join(home, ".ssh", "config")
		writeFiles(t, home, map[string]string{
			".ssh/config": "ProxyJump first,none\nUserKnownHostsFile /tmp/%j_%C\n",
		}, nil)
		s, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: cfg, LocalUser: "op", Home: home})
		if err != nil {
			t.Fatal(err)
		}
		if len(s.UserKnownHostsFiles) != 1 || !strings.HasPrefix(s.UserKnownHostsFiles[0], "/tmp/none_") {
			t.Errorf("got %q, want prefix /tmp/none_", s.UserKnownHostsFiles)
		}
		if hasSSH {
			me, err := user.Current()
			if err != nil {
				t.Fatal(err)
			}
			sMe, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: cfg, LocalUser: me.Username, Home: me.HomeDir})
			if err != nil {
				t.Fatal(err)
			}
			want := sshG(t, cfg, "web1", me.HomeDir)
			if !slices.Equal(sMe.UserKnownHostsFiles, want.UserKnownHostsFiles) {
				t.Errorf("got %q, ssh -G %q", sMe.UserKnownHostsFiles, want.UserKnownHostsFiles)
			}
		}
	})

	t.Run("HostKeyAlias uses ASCII-only lowercasing matching OpenSSH", func(t *testing.T) {
		home := t.TempDir()
		cfg := filepath.Join(home, ".ssh", "config")
		writeFiles(t, home, map[string]string{".ssh/config": "HostKeyAlias ÄÖÜ.EXAMPLE\n"}, nil)
		s, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: cfg, LocalUser: "op", Home: home})
		if err != nil {
			t.Fatal(err)
		}
		if s.HostKeyAlias != "ÄÖÜ.example" {
			t.Errorf("HostKeyAlias = %q, want ÄÖÜ.example", s.HostKeyAlias)
		}
		if hasSSH {
			want := sshG(t, cfg, "web1", home)
			if s.HostKeyAlias != want.HostKeyAlias {
				t.Errorf("got %q, ssh -G %q", s.HostKeyAlias, want.HostKeyAlias)
			}
		}
	})

	t.Run("comment-only UserKnownHostsFile and GlobalKnownHostsFile leave directive unset", func(t *testing.T) {
		home := t.TempDir()
		cfg := filepath.Join(home, ".ssh", "config")
		writeFiles(t, home, map[string]string{
			".ssh/config": "UserKnownHostsFile # comment\nUserKnownHostsFile /tmp/u\nGlobalKnownHostsFile # comment\nGlobalKnownHostsFile /tmp/g\n",
		}, nil)
		s, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{UserConfig: cfg, LocalUser: "op", Home: home})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(s.UserKnownHostsFiles, []string{"/tmp/u"}) || !slices.Equal(s.GlobalKnownHostsFiles, []string{"/tmp/g"}) {
			t.Errorf("got user=%q global=%q", s.UserKnownHostsFiles, s.GlobalKnownHostsFiles)
		}
	})

	t.Run("SystemConfig and Include precedence for new directives", func(t *testing.T) {
		home := t.TempDir()
		writeFiles(t, home, map[string]string{
			".ssh/config":        "Include {home}/inc.conf\n",
			"inc.conf":           "Host web1\n  HostKeyAlias FromInc\n  UserKnownHostsFile /tmp/from-inc\n",
			"etc/ssh/ssh_config": "Host web1\n  HostKeyAlias FromSys\n  StrictHostKeyChecking no\n  GlobalKnownHostsFile /tmp/from-sys\n",
		}, nil)
		s, err := sshconfig.Resolve(t.Context(), "web1", sshconfig.Options{
			UserConfig:   filepath.Join(home, ".ssh", "config"),
			SystemConfig: filepath.Join(home, "etc", "ssh", "ssh_config"),
			LocalUser:    "op",
			Home:         home,
		})
		if err != nil {
			t.Fatal(err)
		}
		if s.HostKeyAlias != "frominc" || s.StrictHostKeyChecking != sshconfig.StrictHostKeyNo ||
			!slices.Equal(s.UserKnownHostsFiles, []string{"/tmp/from-inc"}) ||
			!slices.Equal(s.GlobalKnownHostsFiles, []string{"/tmp/from-sys"}) {
			t.Errorf("unexpected SystemConfig/Include settings: %+v", s)
		}
	})

	t.Run("DefaultGlobalKnownHostsFiles is cloned and safe for concurrent Resolve", func(t *testing.T) {
		defaults := []string{"/tmp/g1"}
		opts := sshconfig.Options{
			LocalUser:                    "op",
			Home:                         t.TempDir(),
			DefaultGlobalKnownHostsFiles: defaults,
		}
		s1, err := sshconfig.Resolve(t.Context(), "web1", opts)
		if err != nil {
			t.Fatal(err)
		}
		s1.GlobalKnownHostsFiles[0] = "/tmp/mutated"
		s2, err := sshconfig.Resolve(t.Context(), "web1", opts)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(s2.GlobalKnownHostsFiles, []string{"/tmp/g1"}) {
			t.Errorf("caller slice mutation leaked: %q", s2.GlobalKnownHostsFiles)
		}
	})
}
