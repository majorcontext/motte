// Package testserver starts a real motte server in the process of a caller's test.
package testserver

import (
	"context"
	"fmt"
	"github.com/coder/quartz"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity"
	"go.majorcontext.com/motte/identity/devicekey"
	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/bucket/fs"
	"go.majorcontext.com/motte/internal/bucket/mem"
	"go.majorcontext.com/motte/internal/meta/postgres"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/internal/pgtest"
	"go.majorcontext.com/motte/internal/server"
	mstore "go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/tools/testcount"
)

// DSNEnv is the environment variable that Start reads when it gets no DSN.
const DSNEnv = pgtest.DSNEnv

// Server is a running store. Its control-plane key signs every scope. Its node key signs only node grants.
type Server struct {
	URL string
	// Pool reaches the schema of the server, for a test that sets up a state no route can make. A SQLite server leaves it nil.
	Pool *pgxpool.Pool
	// Replicas are the URLs of the extra servers that WithReplicas started on the state and keys of this one.
	Replicas []string
	store    meta.Store
	// PositionPasses receives a value after a backfill pass of a server that WithRun started, and drops a value when it
	// holds one already.
	PositionPasses <-chan struct{}
	// Operator is the control-plane signer.
	Operator grant.Signer
	// Node is the node signer.
	Node grant.Signer
	// Expire is the latest expiry of the grants that the helpers mint; a grant also expires within the life that its scope allows.
	Expire time.Time
	// now is time.Now when it is nil, as in a Server that a test builds.
	now func() time.Time
}

// Limits lowers the size limits of one test, so that it crosses the same boundaries with small bodies. A zero field
// keeps the limit. The limits belong to the one server.
type Limits struct {
	// Object is the largest object that a put accepts, in bytes.
	Object int
	// Window bounds the JSON text that the decoder holds for one object, in bytes.
	Window int64
	// TreeFirst is the first reservation of a tree read, and TreeFixed the fixed part of every later one, in bytes.
	TreeFirst, TreeFixed int64
	// FetchLarge is the reservation above which a fetch takes one of the FetchSlots slots of large fetches.
	FetchLarge int64
	FetchSlots int
	// LayerBulk is the number of entries of one bulk tree read of the closure check of a layer.
	LayerBulk      int
	LayerRows      int
	LayerBytes     int64
	LayerAge       time.Duration
	LayerTimeout   time.Duration
	LayerBulkBytes int64
	// PositionPage is the most positions that one unit or one backfill page writes.
	PositionPage int
	// WriteStall is the longest that a write of one chunk of a response waits for its client to read.
	WriteStall           time.Duration
	BodyTimeout          time.Duration
	BodyStart, BodyPause time.Duration
	SearchFiles          int
	SearchDeadline       time.Duration
	HistoryDeadline      time.Duration
	HistoryPage          int64
	HistoryTrees         int64
	HistoryEntries       int
	HistoryCommitData    int64
	HistoryCommitChanges int64
	HistoryCommitTrees   int64
	HistoryCommitEntries int
	HistorySteps         int
	HistoryCommits       int
	HistoryPath          int
	HistoryRanges        int
	HistoryRequestRanges int
	// HomeWait, HomeCall and HomeIdle are the time limits of the reads from the home of a repository.
	HomeWait, HomeCall, HomeIdle time.Duration
	// AncestorWalk is the most commits of a walk that proves that a tip descends from another.
	AncestorWalk int
	// HomeHistory is the most names in the sets of a push to a home and of the proof of a move back.
	HomeHistory int
	// SmallDrain bounds the drain of one ref or land request.
	SmallDrain mstore.DrainLimits
	// SmallAdmission holds the marks at which a replica stops and again takes small commits.
	SmallAdmission server.SmallAdmission
	// History bounds the builds of history packs.
	History mstore.HistoryLimits
}

type options struct {
	postgres      bool
	dsn           string
	required      bool
	template      string
	memory        bool
	meta          meta.Store
	limits        *Limits
	search        bool
	history       bool
	historyRoutes bool
	native        bool
	replicas      int
	faults        *Faults
	change        func(*server.Config)
	small         bool
	run           bool
	wrap          func(meta.Store) meta.Store
	now           func() time.Time
}

// Option changes how New starts a server.
type Option func(*options)

// WithPostgres runs the server on a fresh schema of the PostgreSQL database at dsn. An empty dsn is read from DSNEnv,
// and then from the throwaway cluster of the package. Without a database the test skips, unless Required is set.
func WithPostgres(dsn string) Option { return func(o *options) { o.postgres, o.dsn = true, dsn } }

// Required makes a missing PostgreSQL database fail the test instead of skipping it.
func Required() Option { return func(o *options) { o.required = true } }

// Template starts a SQLite server from a copy of the migrated database file at path. It has no effect on PostgreSQL.
func Template(path string) Option { return func(o *options) { o.template = path } }

// InMemory keeps the metadata and the objects of a SQLite server in memory, so no commit waits for a disk. It cannot
// be combined with WithPostgres, and it makes Template redundant: the database starts from the migrated image.
func InMemory() Option { return func(o *options) { o.memory = true } }

// WithMeta runs the server on the metadata store st, with a filesystem bucket. It cannot be combined with
// WithPostgres or InMemory.
func WithMeta(st meta.Store) Option { return func(o *options) { o.meta = st } }

func WithClock(c quartz.Clock) Option {
	return func(o *options) {
		prev := o.change
		o.change = func(cfg *server.Config) {
			if prev != nil {
				prev(cfg)
			}
			cfg.Clock = c
		}
	}
}

// WithNow is the clock of the expiry of the grants that the server verifies and mints and that the helpers mint.
func WithNow(now func() time.Time) Option {
	return func(o *options) {
		changing(func(c *server.Config) { c.Now = now })(o)
		o.now = now
	}
}

func WithSearch() Option { return func(o *options) { o.search = true } }

// WithHistoryPack registers the history pack route, as MOTTE_HISTORY_PACK=on does.
func WithHistoryPack() Option { return func(o *options) { o.history = true } }

// WithNodeKeys takes a placement in a claim, as MOTTE_NODE_KEYS=on does.
func WithNodeKeys() Option {
	return changing(func(c *server.Config) { c.NodeKeys = true })
}

// WithLandNames refuses names in lands and in moves of protected refs, as MOTTE_LAND_NAMES=on does.
func WithLandNames() Option {
	return changing(func(c *server.Config) { c.Lands.RefuseNames = true })
}

func WithSmallCommit() Option { return func(o *options) { o.small = true } }

func WithHistory() Option { return func(o *options) { o.historyRoutes = true } }

// WithNativePack makes the server write native pack layers for every repository, as MOTTE_NATIVE_PACK=on does.
func WithNativePack() Option { return func(o *options) { o.native = true } }

// WithHomes makes the server know other servers by name, as MOTTE_HOMES does. No server answers at their URLs.
func WithHomes(names ...string) Option {
	return changing(func(c *server.Config) {
		c.Homes = map[string]server.Home{}
		for _, name := range names {
			c.Homes[name] = server.Home{URL: "https://" + name + ".invalid"}
		}
	})
}

// WithAudience is the public URL that the grants of other servers must name.
func WithAudience(url string) Option {
	return changing(func(c *server.Config) { c.Audience = url })
}

// WithHomeAt makes the server read the refs and the commits of a repository whose home is name from the server at url,
// with grants that signer mints.
func WithHomeAt(name, url string, signer grant.Signer) Option {
	return changing(func(c *server.Config) {
		c.Homes = map[string]server.Home{name: {URL: url, Signer: signer}}
	})
}

// changing adds change to the changes of the options before it.
func changing(change func(*server.Config)) Option {
	return func(o *options) {
		prev := o.change
		o.change = func(c *server.Config) {
			if prev != nil {
				prev(c)
			}
			change(c)
		}
	}
}

// WithLimits lowers the size limits of the server for the test.
func WithLimits(l Limits) Option { return func(o *options) { o.limits = &l } }

// Faults makes the server fail or wait on the calls that tests need to break. A nil field changes nothing. A function
// runs before its call, and a non-nil error fails the call; a function that blocks holds the call.
type Faults struct {
	// FinishLands runs before the leader records the results of a batch of lands.
	FinishLands func(ctx context.Context) error
	// ProtectedRefs runs before the server reads the ref patterns of a repository.
	ProtectedRefs func(ctx context.Context) error
	// BucketGet runs before the server reads the object at key, whole or in a range.
	BucketGet func(ctx context.Context, key string) error
	// BucketCreate runs before the server writes the object at key.
	BucketCreate func(ctx context.Context, key string) error
}

// WithIdentity makes the server accept the identity verifier v and the access rules.
func WithIdentity(v identity.Verifier, rules identity.Rules) Option {
	return func(o *options) {
		o.change = func(c *server.Config) { c.Identity, c.Rules = v, rules }
	}
}

// WithDeviceKeys makes every server of the test accept grants that a registered device key or a delegated agent key
// signed, verified by v.
func WithDeviceKeys(v *devicekey.Verifier) Option {
	return changing(func(c *server.Config) { c.DeviceKeys = v })
}

// WithFaults applies faults to the server and its replicas.
func WithFaults(f Faults) Option { return func(o *options) { o.faults = &f } }

// WithReplicas starts n more servers on the state and keys of the first, each with its own instance name. Their URLs
// are Server.Replicas.
func WithReplicas(n int) Option { return func(o *options) { o.replicas = n } }

// WithRun runs the background loop of each server, with a poll of 20 milliseconds: backfills, event delivery and lands
// that a replica left.
func WithRun() Option { return func(o *options) { o.run = true } }

// WithMetaWrap runs the servers over the store that wrap returns for the store of the test, for a test that acts between
// two reads of the server.
func WithMetaWrap(wrap func(meta.Store) meta.Store) Option { return func(o *options) { o.wrap = wrap } }

// Start runs a server on a temporary SQLite database and a temporary filesystem bucket, or on PostgreSQL with
// WithPostgres.
func Start(t testing.TB, opts ...Option) *Server {
	t.Helper()
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	if o.native {
		prev := o.change
		o.change = func(c *server.Config) {
			if prev != nil {
				prev(c)
			}
			c.NativeWrites = func(mstore.Repo) bool { return true }
		}
	}
	if o.small {
		prev := o.change
		o.change = func(c *server.Config) {
			if prev != nil {
				prev(c)
			}
			c.SmallCommit = true
		}
	}
	if o.history {
		prev := o.change
		o.change = func(c *server.Config) {
			if prev != nil {
				prev(c)
			}
			c.HistoryPack = true
		}
	}
	if o.search {
		prev := o.change
		o.change = func(c *server.Config) {
			if prev != nil {
				prev(c)
			}
			c.Search = true
		}
	}
	if o.historyRoutes {
		prev := o.change
		o.change = func(c *server.Config) {
			if prev != nil {
				prev(c)
			}
			c.History = true
		}
	}
	if l := o.limits; l != nil {
		prev := o.change
		o.change = func(c *server.Config) {
			if prev != nil {
				prev(c)
			}
			c.Limits = server.Limits{Object: l.Object, DecodeWindow: l.Window, TreeReserve: l.TreeFirst, TreeSlack: l.TreeFixed, FetchLarge: l.FetchLarge, FetchSlots: l.FetchSlots, LayerBulk: l.LayerBulk, LayerRows: l.LayerRows, LayerBytes: l.LayerBytes, LayerAge: l.LayerAge, LayerTimeout: l.LayerTimeout, LayerBulkBytes: l.LayerBulkBytes, PositionPage: l.PositionPage, WriteStall: l.WriteStall, SearchFiles: l.SearchFiles, SearchDeadline: l.SearchDeadline, SmallDrain: l.SmallDrain, SmallAdmission: l.SmallAdmission, History: l.History, HistoryDeadline: l.HistoryDeadline, HistoryPage: l.HistoryPage, HistoryTrees: l.HistoryTrees, HistoryEntries: l.HistoryEntries, HistoryCommitData: l.HistoryCommitData, HistoryCommitChanges: l.HistoryCommitChanges, HistoryCommitTrees: l.HistoryCommitTrees, HistoryCommitEntries: l.HistoryCommitEntries, HistorySteps: l.HistorySteps, HistoryCommits: l.HistoryCommits, HistoryPath: l.HistoryPath, HistoryRanges: l.HistoryRanges, HistoryRequestRanges: l.HistoryRequestRanges, BodyTimeout: l.BodyTimeout, BodyStart: l.BodyStart, BodyPause: l.BodyPause, HomeWait: l.HomeWait, HomeCall: l.HomeCall, HomeIdle: l.HomeIdle, AncestorWalk: l.AncestorWalk, HomeHistory: l.HomeHistory}
		}
	}
	if o.meta != nil && (o.postgres || o.memory) {
		t.Fatal("testserver: WithMeta excludes WithPostgres and InMemory")
	}
	if o.meta != nil {
		return run(t, o.meta, o)
	}
	if o.postgres && o.memory {
		t.Fatal("testserver: InMemory and WithPostgres exclude each other")
	}
	if o.postgres {
		pool := pgtest.Pool
		if o.required {
			pool = pgtest.RequiredPool
		}
		p := pool(t, o.dsn)
		s := run(t, &postgres.Store{Pool: p}, o)
		s.Pool = p
		return s
	}
	return startSQLite(t, o)
}

func startSQLite(t testing.TB, o options) *Server {
	t.Helper()
	if o.memory {
		db, err := sqlite.Open(context.Background(), sqlite.Memory)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return run(t, db, o)
	}
	file := filepath.Join(t.TempDir(), "meta.db")
	if o.template != "" {
		raw, err := os.ReadFile(o.template)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	db, err := sqlite.Open(context.Background(), file)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return run(t, db, o)
}

func run(t testing.TB, store meta.Store, o options) *Server {
	t.Helper()
	var bkt bucket.Store = mem.New()
	if !o.memory {
		root, err := fs.NewUnsynced(t, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		bkt = root.Bucket("motte")
	}
	cpKey, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	nodeKey, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	cpPub, nodePub := cpKey.Public(), nodeKey.Public()
	verifier := grant.NewVerifier(
		grant.Key{Kid: "cp", Public: cpPub, Scopes: []grant.Scope{grant.ScopeNode, grant.ScopeRead, grant.ScopeWrite, grant.ScopeImport, grant.ScopeOperator, grant.ScopeMerge, grant.ScopeBind, grant.ScopeNodeKey}},
		grant.Key{Kid: "node", Public: nodePub, Scopes: []grant.Scope{grant.ScopeNode}})
	var settles []func()
	passes := make(chan struct{}, 1)
	build := func(instance string) *httptest.Server {
		testcount.Add(t, testcount.Servers)
		cfg := server.Config{Meta: store, Bucket: bkt, Verifier: verifier, Events: server.EventsConfig{Instance: instance, Allow: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8"), netip.MustParsePrefix("::1/128")}}, RangeCacheBytes: mstore.DefaultRangeCacheBytes}
		if f := o.faults; f != nil {
			cfg.Meta, cfg.Bucket = faultMeta{store, *f}, faultBucket{bkt, *f}
			if sm, ok := store.(smallstore.Store); ok {
				cfg.Meta = struct {
					faultMeta
					smallstore.Store
				}{faultMeta{store, *f}, sm}
			}
		}
		if o.change != nil {
			o.change(&cfg)
		}
		if o.wrap != nil {
			cfg.Meta = o.wrap(cfg.Meta)
		}
		if cfg.NodeKeys && cfg.DeviceKeys == nil {
			cfg.DeviceKeys = &devicekey.Verifier{Keys: cfg.Meta, Now: cfg.Now}
		}
		if o.run {
			cfg.AfterPositionPass = func() {
				select {
				case passes <- struct{}{}:
				default:
				}
			}
		}
		if o.run {
			cfg.Events.Poll = 20 * time.Millisecond
		}
		srv := server.New(cfg)
		settles = append(settles, srv.Settle)
		ts := httptest.NewServer(srv.Handler())
		t.Cleanup(srv.Close)
		t.Cleanup(ts.Close)
		if o.run {
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { _ = srv.Run(ctx); close(done) }()
			t.Cleanup(func() { cancel(); <-done })
		}
		return ts
	}
	s := &Server{
		store: store, PositionPasses: passes, Operator: grant.Signer{Kid: "cp", Key: cpKey}, Node: grant.Signer{Kid: "node", Key: nodeKey},
		Expire: time.Now().Add(time.Hour), now: o.now,
	}
	t.Cleanup(func() { testhook.Unregister(s) })
	first := build("")
	s.URL = first.URL
	testhook.Register(s, testhook.Stack{Meta: store, Bucket: bkt, Verifier: verifier, Handler: first.Config.Handler, Settle: func() {
		for _, f := range settles {
			f()
		}
	}})
	for i := range o.replicas {
		s.Replicas = append(s.Replicas, build(fmt.Sprintf("replica-%d", i+1)).URL)
	}
	return s
}

// PruneEvents removes the events that the server wrote before the time, as retention does, for a test that needs a
// cursor that the server no longer holds.
func (s *Server) PruneEvents(t testing.TB, before time.Time) {
	t.Helper()
	if err := s.store.PruneEvents(context.Background(), before); err != nil {
		t.Fatal(err)
	}
}

// Mint signs c with signer and sets the expiry of the server when c has none.
func (s *Server) Mint(t testing.TB, signer grant.Signer, c grant.Claims) string {
	t.Helper()
	if c.Exp == 0 {
		now := time.Now
		if s.now != nil {
			now = s.now
		}
		c.Exp = min(s.Expire.Unix(), now().Add(grant.MaxLife(c.Scope)).Unix())
	}
	tok, err := signer.Mint(c)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

// OperatorGrant mints an operator grant.
func (s *Server) OperatorGrant(t testing.TB) string {
	t.Helper()
	return s.Mint(t, s.Operator, grant.Claims{Scope: grant.ScopeOperator})
}

// NodeGrant mints a node grant with the node key.
func (s *Server) NodeGrant(t testing.TB, workspace string, epoch uint64, repo string) string {
	t.Helper()
	return s.Mint(t, s.Node, grant.Claims{Scope: grant.ScopeNode, WS: workspace, Epoch: epoch, Repo: repo})
}

// ReadGrant mints a read grant.
func (s *Server) ReadGrant(t testing.TB, repo string) string {
	t.Helper()
	return s.Mint(t, s.Operator, grant.Claims{Scope: grant.ScopeRead, Repo: repo})
}

// WriteGrant mints a write grant.
func (s *Server) WriteGrant(t testing.TB, repo string) string {
	t.Helper()
	return s.Mint(t, s.Operator, grant.Claims{Scope: grant.ScopeWrite, Repo: repo})
}

// ImportGrant mints an import grant.
func (s *Server) ImportGrant(t testing.TB, repo string) string {
	t.Helper()
	return s.Mint(t, s.Operator, grant.Claims{Scope: grant.ScopeImport, Repo: repo})
}

// MergeGrant mints a merge grant that may move any ref.
func (s *Server) MergeGrant(t testing.TB, repo string) string {
	t.Helper()
	return s.Mint(t, s.Operator, grant.Claims{Scope: grant.ScopeMerge, Repo: repo, Refs: []string{"*"}})
}

// Client returns a client that sends token on every call. A call has no time limit unless opts set one, so a test does
// not depend on the speed of the machine; the context of the call still ends it.
func (s *Server) Client(token string, opts ...client.Option) *client.Client {
	return client.New(s.URL, client.StaticGrant(token), append([]client.Option{client.WithBudget(0)}, opts...)...)
}
