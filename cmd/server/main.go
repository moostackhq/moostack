// Command server serves a cluster's HTTP API and web console from inside the
// cluster. server token prints a login token (or a short-lived API bearer token
// with -api) from the server running in the same container.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/builder"
	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

const (
	defaultTokenSocket  = "/run/server/server.sock"
	defaultDBPath       = "/var/lib/moostack/server.db"
	defaultRegistryDir  = "/run/registry"
)

func main() {
	os.Exit(command(os.Args[1:], os.Stdout, os.Stderr, inCluster))
}

func inCluster() (server.Cluster, error) {
	return k3s.InCluster()
}

func command(args []string, stdout, stderr io.Writer, connect func() (server.Cluster, error)) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	go func() {
		<-ctx.Done()
		stop()
	}()
	if err := run(ctx, args, stdout, connect); err != nil {
		fmt.Fprintf(stderr, "server: %v\n", err)
		return 1
	}
	return 0
}

func run(ctx context.Context, args []string, stdout io.Writer, connect func() (server.Cluster, error)) error {
	if len(args) > 0 {
		switch args[0] {
		case "token":
			return token(ctx, args[1:], stdout)
		case "build-plan":
			return runBuildPlanCmd(args[1:], stdout)
		case "build-push":
			return runBuildPushCmd(ctx, args[1:], stdout)
		}
	}
	return serve(ctx, args, stdout, connect)
}

func runBuildPlanCmd(args []string, stdout io.Writer) error {
	flags := flag.NewFlagSet("server build-plan", flag.ContinueOnError)
	srcDir := flags.String("src", "", "directory holding cloned repository source")
	outDir := flags.String("out", "", "directory to write plan.json and targets.tsv")
	subpath := flags.String("subpath", "", "optional subdirectory within repository")
	appFileMode := flags.Bool("appfile", false, "parse app.yaml from source repository")
	envOverlay := flags.String("env", "", "optional environment overlay for app.<env>.yaml")
	targetsJSON := flags.String("targets-json", "", "JSON-encoded build targets for UI build mode")
	project := flags.String("project", "", "expected project name")
	appEnv := flags.String("app-env", "", "expected environment name")
	appName := flags.String("app", "", "expected app name")
	if help, err := parse(flags, args, stdout); help || err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("server build-plan takes no positional arguments")
	}
	return builder.RunBuildPlan(builder.BuildPlanOptions{
		SrcDir:      *srcDir,
		OutDir:      *outDir,
		Subpath:     *subpath,
		AppFileMode: *appFileMode,
		EnvOverlay:  *envOverlay,
		TargetsJSON: *targetsJSON,
		AppRef: model.AppRef{
			Project:     *project,
			Environment: *appEnv,
			Name:        *appName,
		},
	})
}

func runBuildPushCmd(ctx context.Context, args []string, stdout io.Writer) error {
	flags := flag.NewFlagSet("server build-push", flag.ContinueOnError)
	planPath := flags.String("plan", "", "path to plan.json")
	outDir := flags.String("out", "", "directory holding built OCI layouts")
	endpoint := flags.String("endpoint", "", "internal builder proxy endpoint URL")
	tokenFile := flags.String("token-file", "", "path to file containing build push token")
	buildID := flags.String("build-id", "", "build identifier")
	arch := flags.String("arch", "", "target architecture")
	planOnly := flags.Bool("plan-only", false, "report parsed plan metadata without pushing built images")
	if help, err := parse(flags, args, stdout); help || err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("server build-push takes no positional arguments")
	}
	return builder.RunBuildPush(ctx, builder.BuildPushOptions{
		PlanPath:  *planPath,
		OutDir:    *outDir,
		Endpoint:  *endpoint,
		TokenFile: *tokenFile,
		BuildID:   *buildID,
		Arch:      *arch,
		PlanOnly:  *planOnly,
		Stdout:    stdout,
	})
}

func serve(ctx context.Context, args []string, stdout io.Writer, connect func() (server.Cluster, error)) error {
	flags := flag.NewFlagSet("server", flag.ContinueOnError)
	listen := flags.String("listen", ":8080", "the address to serve on")
	builderListen := flags.String("builder-listen", ":8081", "the internal address for builder registry pushes (empty disables)")
	socket := flags.String("socket", defaultTokenSocket, "the socket file to issue tokens on")
	dbPath := flags.String("db", defaultDBPath, "the database file path")
	registryDir := flags.String("registry-dir", defaultRegistryDir, "directory holding mounted registry TLS credentials")
	version := flags.Bool("version", false, "print the version")
	if help, err := parse(flags, args, stdout); help || err != nil {
		return err
	}
	if *version {
		if flags.NArg() != 0 {
			return errors.New("server -version takes no arguments")
		}
		_, err := fmt.Fprintln(stdout, buildinfo.Current().Line("server"))
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("server takes no arguments besides token, build-plan, or build-push")
	}
	if *listen == "" {
		return errors.New("-listen is empty")
	}
	if *dbPath == "" {
		return errors.New("-db is empty")
	}

	cluster, err := connect()
	if err != nil {
		return err
	}
	web, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	var builderLn net.Listener
	if *builderListen != "" {
		builderLn, err = net.Listen("tcp", *builderListen)
		if err != nil {
			_ = web.Close()
			return err
		}
	}
	closeAll := func() {
		if builderLn != nil {
			_ = builderLn.Close()
		}
		_ = web.Close()
	}
	tokenSocket, err := server.ListenTokenSocket(*socket)
	if err != nil {
		closeAll()
		return err
	}

	regClient, err := server.LoadRegistryClient(*registryDir)
	if err != nil {
		_ = tokenSocket.Close()
		closeAll()
		return fmt.Errorf("loading registry credentials: %w", err)
	}

	st, err := sqlite.Open(ctx, *dbPath)
	if err != nil {
		_ = tokenSocket.Close()
		closeAll()
		return err
	}
	defer st.Close()

	bootID := randomID()
	svc := server.NewServiceWithOptions(cluster, st, bootID, server.WithRegistry(regClient))
	if err := seedBootstrapMeta(ctx, st, svc, bootID); err != nil {
		_ = tokenSocket.Close()
		closeAll()
		return err
	}
	if _, err := svc.RecoverOperations(ctx); err != nil {
		_ = tokenSocket.Close()
		closeAll()
		return fmt.Errorf("recovering interrupted operations: %w", err)
	}

	authSvc := auth.New(st)
	return server.New(svc, authSvc).ServeWithBuilder(ctx, web, builderLn, tokenSocket)
}

func seedBootstrapMeta(ctx context.Context, st store.Store, svc *server.Service, bootID string) error {
	meta := map[string]string{
		"server_version": buildinfo.Current().Version,
		"boot_id":        bootID,
	}
	_, err := st.GetClusterMeta(ctx, "cluster_id")
	if errors.Is(err, store.ErrNotFound) {
		meta["cluster_id"] = "clu_" + randomID()
		meta["initialized_at"] = time.Now().UTC().Format(time.RFC3339)
	} else if err != nil {
		return err
	}
	return svc.SeedMetadata(ctx, meta)
}

func randomID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func token(ctx context.Context, args []string, stdout io.Writer) error {
	flags := flag.NewFlagSet("server token", flag.ContinueOnError)
	socket := flags.String("socket", defaultTokenSocket, "the socket file the server issues tokens on")
	api := flags.Bool("api", false, "issue a short-lived API bearer token instead of a login token")
	if help, err := parse(flags, args, stdout); help || err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("server token takes no arguments")
	}

	var (
		t   string
		err error
	)
	if *api {
		t, err = server.RequestAPIToken(ctx, *socket)
	} else {
		t, err = server.RequestLoginToken(ctx, *socket)
	}
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, t)
	return err
}

func parse(flags *flag.FlagSet, args []string, stdout io.Writer) (help bool, err error) {
	flags.SetOutput(io.Discard)
	err = flags.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		flags.SetOutput(stdout)
		flags.Usage()
		return true, nil
	}
	return false, err
}
