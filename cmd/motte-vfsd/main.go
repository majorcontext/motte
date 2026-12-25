//go:build linux || darwin

// Command motte-vfsd is the node daemon of the virtual workspace. On Linux, "mount" serves one commit of the
// version control store as the read-only FUSE lower layer of a kernel overlay and "csi" serves the CSI node plugin
// that mounts a workspace for each workspace pod of a node. On macOS, "mount-nfs" serves a workspace through a
// loopback NFS mount. On both, "materialize" writes the checkout of a commit to a directory and "import" uploads a
// repository from a remote to the store with an import grant, and "upstream" records an imported commit as the
// upstream tip of a branch.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/importer"
	"go.majorcontext.com/motte/internal/vfs/materialize"
	"go.majorcontext.com/motte/internal/vfs/nodegrant"
	"go.majorcontext.com/motte/internal/vfs/spanexport"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/worldstop"
)

var logger = slog.New(slog.NewJSONHandler(os.Stderr, nil))

// probeCommands run before any telemetry starts: a probe that kubelet runs must stay short and bounded.
var probeCommands = map[string]func(context.Context, []string) error{}

// platformCommands holds the commands of both systems; main_linux.go and main_darwin.go add the ones that need a kernel interface.
var platformCommands = map[string]func(context.Context, []string) error{
	"materialize": runMaterialize,
	"import":      runImport,
	"upstream":    runUpstream,
}

var (
	spanSink   ctl.SpanSink
	spanCounts func() (exported, dropped, failed int64)
)

func main() { os.Exit(run(os.Args, worldstop.Limit)) }

// run calls limit and enables trace export when OTEL_EXPORTER_OTLP_ENDPOINT is set, then runs the command.
func run(args []string, limit func()) int {
	if len(args) < 2 {
		logger.Error("usage: motte-vfsd COMMAND [flags]; COMMAND is one of mount, csi, csi-registrar, mount-nfs, materialize, import, upstream")
		return 2
	}
	if probe, ok := probeCommands[args[1]]; ok {
		if err := probe(context.Background(), args[2:]); err != nil {
			logger.Error("probe failed", "command", args[1], "error", err.Error())
			return 1
		}
		return 0
	}
	limit()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var drainEnd time.Time
	drain := func() (context.Context, context.CancelFunc) {
		if drainEnd.IsZero() {
			drainEnd = time.Now().Add(2 * time.Second)
		}
		return context.WithDeadline(context.Background(), drainEnd)
	}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" {
		exp, err := otlptracehttp.New(ctx)
		if err != nil {
			logger.Error("trace exporter failed", "error", err.Error())
			return 1
		}
		tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp))
		otel.SetTracerProvider(tp)
		defer func() {
			dctx, cancel := drain()
			defer cancel()
			_ = tp.Shutdown(dctx)
		}()
	}
	if sender := spanexport.FromEnv(os.Getenv); sender != nil {
		exp := &spanexport.Exporter{Sender: sender}
		go exp.Run(context.Background())
		spanSink, spanCounts = exp, exp.Counts
		defer func() {
			dctx, cancel := drain()
			defer cancel()
			exp.Close(dctx)
		}()
	}
	otel.SetTextMapPropagator(propagation.TraceContext{})
	cmd, ok := platformCommands[args[1]]
	err := fmt.Errorf("unknown command %q", args[1])
	if ok {
		err = cmd(ctx, args[2:])
	}
	if err != nil {
		logger.Error("motte-vfsd failed", "command", args[1], "error", err.Error())
		return 1
	}
	return 0
}

const grantKeyUsage = `file with the JSON {"kid","key"} of a key that signs a new 60 second grant for each store call; key is a PKCS#8 PEM block of an ML-DSA-65 private key (from motte keygen). Needs -repo. Without it the command uses MOTTE_VFS_GRANT_URL with its bearer, else the static MOTTE_VFS_GRANT`

// storeFlags are the flags both commands need to reach the store.
type storeFlags struct {
	api, commit                             string
	workspace, repo, runtime, mountID, node string
	epoch                                   uint64
	keyFile                                 string
}

// telemetry names the mount in the spans and records of the command.
func (s *storeFlags) telemetry(mode string) tel.Telemetry {
	return tel.Telemetry{Logger: logger, Corr: tel.Correlation{WorkspaceID: s.workspace, Repo: s.repo, MountID: s.mountID, Mode: mode, Runtime: s.runtime, Node: s.node, Epoch: s.epoch}}
}

func (s *storeFlags) register(fl *flag.FlagSet) {
	fl.StringVar(&s.api, "api", "", "store base URL")
	fl.StringVar(&s.commit, "commit", "", "commit to serve")
	fl.StringVar(&s.workspace, "workspace", "", "workspace ID, for telemetry")
	fl.StringVar(&s.repo, "repo", "", "repository text such as native:repo_X; with -grant-key-file it names the repository of the grants, else it is for telemetry")
	fl.StringVar(&s.keyFile, "grant-key-file", "", grantKeyUsage)
	fl.StringVar(&s.runtime, "runtime", "", "sandbox runtime, for telemetry")
	fl.StringVar(&s.mountID, "mount-id", "", "mount ID, for telemetry")
	fl.StringVar(&s.node, "node", os.Getenv("NODE_NAME"), "node name, for telemetry")
	fl.Uint64Var(&s.epoch, "epoch", 0, "claim epoch, for telemetry")
}

// open returns the store client and the commit. The grant comes from the environment, so it stays out of the process list.
func (s *storeFlags) open(mode string) (*store.HTTPStore, gitpack.SHA, error) {
	if s.api == "" {
		return nil, gitpack.SHA{}, errors.New("-api is required")
	}
	grants, err := nodegrant.Resolve(s.keyFile, grant.ScopeRead, s.repo, os.Getenv)
	if err != nil {
		return nil, gitpack.SHA{}, err
	}
	return s.openWith(mode, grants)
}

func (s *storeFlags) openWith(mode string, grants client.GrantFunc) (*store.HTTPStore, gitpack.SHA, error) {
	if s.api == "" {
		return nil, gitpack.SHA{}, errors.New("-api is required")
	}
	sha, err := gitpack.ParseSHA(s.commit)
	if err != nil {
		return nil, sha, fmt.Errorf("-commit: %w", err)
	}
	headers, err := store.HeadersFromEnv()
	if err != nil {
		return nil, sha, err
	}
	return &store.HTTPStore{BaseURL: s.api, Grant: grants, Client: &http.Client{Timeout: 2 * time.Minute}, Headers: headers, Tel: s.telemetry(mode)}, sha, nil
}

func runImport(ctx context.Context, args []string) error {
	fl := flag.NewFlagSet("import", flag.ExitOnError)
	api := fl.String("api", "", "store base URL")
	remote := fl.String("remote", "", "repository to fetch")
	ref := fl.String("ref", "HEAD", "ref to import")
	depth := fl.Int("depth", 1, "history depth; zero imports the whole history as packs of at most about 48 MiB and skips the ranges that the store holds")
	repo := fl.String("repo", "", "repository text such as native:repo_X; required with -grant-key-file")
	keyFile := fl.String("grant-key-file", "", grantKeyUsage)
	if err := fl.Parse(args); err != nil {
		return err
	}
	if *api == "" || *remote == "" {
		return errors.New("-api and -remote are required")
	}
	grants, err := nodegrant.Resolve(*keyFile, grant.ScopeImport, *repo, os.Getenv)
	if err != nil {
		return err
	}
	headers, err := store.HeadersFromEnv()
	if err != nil {
		return err
	}
	st := &store.HTTPStore{BaseURL: *api, Grant: grants, Client: &http.Client{Timeout: 5 * time.Minute}, Headers: headers}
	if *depth == 0 {
		ctx, span := tel.Tracer().Start(ctx, "vcs.import.history")
		sha, stats, err := importer.ImportHistory(ctx, st, *remote, *ref, func(format string, args ...any) { logger.Info(fmt.Sprintf(format, args...)) })
		span.SetAttributes(attribute.String("mark.outcome", stats.Mark), attribute.Int("mark.ranges_skipped", stats.Marked))
		tel.Finish(span, err)
		attrs := []any{"packs", stats.Uploaded, "skipped", stats.Skipped, "bytes", stats.Bytes, "mark.outcome", stats.Mark, "mark.ranges_skipped", stats.Marked}
		if err != nil {
			logger.Error("history imported", append(attrs, "error", err.Error())...)
			return err
		}
		logger.Info("history imported", attrs...)
		fmt.Println(sha)
		return nil
	}
	sha, err := importer.Import(ctx, st, *remote, *ref, *depth)
	if err != nil {
		return err
	}
	fmt.Println(sha)
	return nil
}

func runUpstream(ctx context.Context, args []string) error {
	fl := flag.NewFlagSet("upstream", flag.ExitOnError)
	api := fl.String("api", "", "store base URL")
	remote := fl.String("remote", "", "repository that the branch belongs to")
	branch := fl.String("branch", "", "branch whose upstream tip the commit is; empty is the branch that HEAD of the remote names")
	commit := fl.String("commit", "", "commit that the store holds")
	repo := fl.String("repo", "", "repository text such as native:repo_X; required with -grant-key-file")
	keyFile := fl.String("grant-key-file", "", grantKeyUsage)
	if err := fl.Parse(args); err != nil {
		return err
	}
	if *api == "" || *remote == "" {
		return errors.New("-api and -remote are required")
	}
	sha, err := gitpack.ParseSHA(*commit)
	if err != nil {
		return fmt.Errorf("-commit: %w", err)
	}
	grants, err := nodegrant.Resolve(*keyFile, grant.ScopeImport, *repo, os.Getenv)
	if err != nil {
		return err
	}
	headers, err := store.HeadersFromEnv()
	if err != nil {
		return err
	}
	st := &store.HTTPStore{BaseURL: *api, Grant: grants, Client: &http.Client{Timeout: 5 * time.Minute}, Headers: headers}
	start := time.Now()
	res, err := importer.RecordUpstream(ctx, st, *remote, *branch, sha)
	if err != nil {
		return err
	}
	logger.Info("upstream recorded", "branch", res.Branch, "outcome", res.Outcome, "bytes", res.Bytes, "seconds", time.Since(start).Seconds())
	return nil
}

func runMaterialize(ctx context.Context, args []string) error {
	fl := flag.NewFlagSet("materialize", flag.ExitOnError)
	var sf storeFlags
	sf.register(fl)
	dest := fl.String("dest", "", "directory to write the checkout to")
	marker := fl.String("marker", "", "file that records a finished checkout")
	uid := fl.Int("uid", -1, "owner of the files; -1 keeps the caller")
	gid := fl.Int("gid", -1, "group of the files; -1 keeps the caller")
	if err := fl.Parse(args); err != nil {
		return err
	}
	if *dest == "" || *marker == "" {
		return errors.New("-dest and -marker are required")
	}
	st, sha, err := sf.open("materialize")
	if err != nil {
		return err
	}
	return materialize.MaterializeWith(ctx, sf.telemetry("materialize"), st, sha, *dest, *marker, *uid, *gid)
}
