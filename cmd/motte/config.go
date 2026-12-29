package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity"
	"go.majorcontext.com/motte/identity/oidc"
	"go.majorcontext.com/motte/internal/bucket/s3"
	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/search/trigram"
	"go.majorcontext.com/motte/signing"
)

// eventHost is a host name. Its last label starts with a letter, so an address is none.
var eventHost = regexp.MustCompile(`^([a-zA-Z0-9_]([a-zA-Z0-9_-]*[a-zA-Z0-9_])?\.)*[a-zA-Z]([a-zA-Z0-9-]*[a-zA-Z0-9])?$`)

// isEventHost reports whether text is a host name, with or without a port.
func isEventHost(text string) bool {
	host, port, has := strings.Cut(text, ":")
	if has {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 || port[0] == '0' {
			return false
		}
	}
	return eventHost.MatchString(host)
}

func loadBucket(getenv func(string) string, c *config) error {
	c.bucketKind, c.bucket = getenv("MOTTE_BUCKET_KIND"), getenv("MOTTE_BUCKET")
	if c.bucket == "" {
		return errors.New("MOTTE_BUCKET is required")
	}
	if _, ok := bucketBackendOf(c.bucketKind); !ok {
		return errors.New("MOTTE_BUCKET_KIND must be gcs, s3 or fs")
	}
	return loadS3(getenv, c)
}

func loadS3(getenv func(string) string, c *config) error {
	c.s3 = s3.Options{Endpoint: getenv("MOTTE_S3_ENDPOINT"), Region: getenv("MOTTE_S3_REGION")}
	style := getenv("MOTTE_S3_PATH_STYLE")
	switch style {
	case "true":
		c.s3.PathStyle = true
	case "", "false":
	default:
		return errors.New("MOTTE_S3_PATH_STYLE must be true or false")
	}
	if c.bucketKind != "s3" && (c.s3 != s3.Options{} || style != "") {
		return errors.New("MOTTE_S3_* variables need MOTTE_BUCKET_KIND=s3")
	}
	return nil
}

type config struct {
	log          *slog.Logger
	listen       string
	meta         string
	databaseURL  string
	sqlitePath   string
	d1URL        string
	d1Token      string
	bucketKind   string
	bucket       string
	s3           s3.Options
	keys         []grant.Key
	homes        map[string]server.Home
	audience     string
	otlp         bool
	importBound  bool
	retention    time.Duration
	eventAllow   []netip.Prefix
	eventHosts   []string
	oidc         *oidc.Config
	oidcRules    identity.Rules
	tlsCert      string
	tlsKey       string
	maintenance  bool
	maintWorkers int
	maintStep    time.Duration
	compactEvery time.Duration
	compactGrace time.Duration
	pprof        string
	metrics      string
	// hedge starts a duplicate of a slow read; the gcs backend only.
	hedge bool
	// warnings name each variable that is set and that this release ignores or reads differently.
	warnings []string
	// rangeCacheMiB is the memory of the range cache in MiB; 0 turns it off.
	rangeCacheMiB int
	// walkRefs are the refs whose commit walk the service computes after each move; nil means the default branch.
	walkRefs    []string
	search      bool
	historyPack bool
	landNames   bool
	nodeKeys    bool
	history     bool
	convert     bool
	smallCommit bool
	native      func(store.Repo) bool

	searchScratch    string
	searchScratchMiB int
	// Zero takes the server default.
	layerRows int
	layerGiB  int
	layerAge  time.Duration
}

// loadConfig reads the configuration from the environment.
//
//	MOTTE_LISTEN        listen address, default :8080
//	MOTTE_META          postgres (default), sqlite or d1
//	MOTTE_DATABASE_URL  PostgreSQL DSN, for postgres
//	MOTTE_SQLITE_PATH   database file, for sqlite
//	MOTTE_D1_URL        address of the D1 proxy, for d1
//	MOTTE_D1_TOKEN      bearer secret of the D1 proxy, for d1
//	MOTTE_BUCKET_KIND   gcs, s3 or fs
//	MOTTE_BUCKET        bucket name for gcs and s3, directory for fs
//	MOTTE_S3_ENDPOINT   optional, s3 only: base URL of an S3-compatible service
//	MOTTE_S3_REGION     s3 only: bucket region, default from the AWS SDK chain
//	MOTTE_S3_PATH_STYLE optional, s3 only: true or false, default false
//	MOTTE_TRUSTED_KEYS  JSON list of {"kid","key","scopes"}; key is the base64 raw ML-DSA-65 public key (1952 bytes)
//	MOTTE_HOMES         optional; JSON object from a server name to {"url","kid","key_file"}; the servers that may own the refs of a repository
//	MOTTE_AUDIENCE      optional; the public URL of this service, which the grants of other servers name; without it they are refused
//	MOTTE_OIDC_ISSUER   optional; enables OIDC identities on the git routes: the exact iss claim
//	MOTTE_OIDC_AUDIENCE the aud claim; required with the issuer
//	MOTTE_OIDC_RULES    JSON list of {"principals","repos","scope"}; scope is read or write, or admin with no repos; required with the issuer
//	MOTTE_OIDC_KEYS_URL optional; the address of the key set, default the jwks_uri of the discovery document of the issuer
//	MOTTE_OIDC_HEADER   optional; the header that carries the JWT, default Authorization
//	MOTTE_OIDC_CLAIM    optional; the claim that the rules match, default email
//	MOTTE_OIDC_ALGS     optional; comma-separated algorithms, default RS256
//	MOTTE_TLS_CERT      optional; PEM certificate chain; serves TLS with MOTTE_TLS_KEY
//	MOTTE_TLS_KEY       optional; PEM private key
//	MOTTE_EVENT_RETENTION  how long a ref event is kept, a Go duration, default 336h
//	MOTTE_EVENT_ALLOW      optional; comma-separated receivers that are not public and that an event may go to: address prefixes, such as 10.0.0.0/8, and host names, such as receiver.apps.svc.cluster.local or receiver.apps.svc.cluster.local:8080
//	MOTTE_MAINTENANCE      on (default) or pause; on runs pack compaction, layer merges and file deletion on this replica
//	MOTTE_COMPACTION       deprecated: true is on and false is pause
//	MOTTE_COMPACTION_INTERVAL  wait between maintenance passes, a Go duration, default 30s
//	MOTTE_COMPACTION_GRACE     how long a retired file stays before deletion, a Go duration, default 1h
//	MOTTE_NATIVE_PACK          experimental; off (default), on, or repos:<repo>,<repo>; the repositories whose writes make native pack layers
//	MOTTE_NATIVE_CONVERT       experimental; on or off (default); on lets maintenance convert the oldest native layers of a repository to git layers
//	MOTTE_SEARCH               experimental; on or off (default); on registers POST /v1/vcs/search and builds the search index
//	MOTTE_HISTORY_PACK         experimental; on or off (default); on registers GET /v1/vcs/history-pack/{sha}
//	MOTTE_HISTORY              experimental; on or off (default); on registers GET /v1/vcs/diff, GET /v1/vcs/log/{sha} and POST /v1/vcs/merge-base
//	MOTTE_SMALL_COMMIT         experimental; on or off (default); on registers POST /v1/vcs/commit-small and reads inline bodies; needs PostgreSQL or SQLite
//	MOTTE_LAND_NAMES           on or off (default); on refuses a land or a move of a protected ref that adds an entry with a refused name, as a git push always does
//	MOTTE_NODE_KEYS            on or off (default); on takes a placement in a claim
//	MOTTE_SEARCH_SCRATCH       directory of the scratch files of a search index job, default the temporary directory
//	MOTTE_SEARCH_SCRATCH_MIB   most scratch bytes of one search index job, in MiB, default 2048
//	MOTTE_WALK_REFS            optional; comma-separated refs whose default commit walk is computed after each move, default the default branch; off turns it off
//	MOTTE_RANGE_CACHE_MIB      memory of the cache of pack ranges that requests share, in MiB, default 256; 0 turns it off
//	MOTTE_LAYER_ROWS           most workspace layer rows of one repository, default 16
//	MOTTE_LAYER_GIB            most GiB that the layers of one repository name, default 16
//	MOTTE_LAYER_AGE            how long an unused layer row stays, a Go duration, default 720h
//	MOTTE_PPROF                optional; address of a listener that serves /debug/pprof with the mutex and block profiles, apart from MOTTE_LISTEN
//	MOTTE_METRICS              optional; address of a listener that serves /metrics, which MOTTE_LISTEN then does not serve
//	MOTTE_GCS_HEDGE            gcs only: on (default) or off; on starts a duplicate of a slow range read
//	OTEL_EXPORTER_OTLP_ENDPOINT  optional; enables trace export
func loadConfig(getenv func(string) string) (config, error) {
	c := config{
		listen:      getenv("MOTTE_LISTEN"),
		meta:        getenv("MOTTE_META"),
		databaseURL: getenv("MOTTE_DATABASE_URL"),
		sqlitePath:  getenv("MOTTE_SQLITE_PATH"),
		d1URL:       getenv("MOTTE_D1_URL"),
		d1Token:     getenv("MOTTE_D1_TOKEN"),
		otlp:        getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "",
	}
	if c.listen == "" {
		c.listen = ":8080"
	}
	if c.meta == "" {
		c.meta = "postgres"
	}
	mb, ok := metaBackendOf(c.meta)
	switch {
	case !ok:
		return config{}, errors.New("MOTTE_META must be postgres, sqlite or d1")
	}
	for _, name := range mb.required {
		if getenv(name) == "" {
			return config{}, errors.New(name + " is required")
		}
	}
	if err := loadBucket(getenv, &c); err != nil {
		return config{}, err
	}
	if text := getenv("MOTTE_EVENT_RETENTION"); text != "" {
		d, err := time.ParseDuration(text)
		if err != nil || d <= 0 {
			return config{}, errors.New("MOTTE_EVENT_RETENTION must be a positive duration")
		}
		c.retention = d
	}
	if text := getenv("MOTTE_EVENT_ALLOW"); text != "" {
		for i, p := range strings.Split(text, ",") {
			p = strings.TrimSpace(p)
			if isEventHost(p) {
				c.eventHosts = append(c.eventHosts, p)
				continue
			}
			prefix, err := netip.ParsePrefix(p)
			if err != nil || prefix != prefix.Masked() || prefix.Addr().Is4In6() {
				return config{}, fmt.Errorf("MOTTE_EVENT_ALLOW entry %d is no address prefix, such as 10.0.0.0/8, and no host name, such as receiver.example.com or receiver.example.com:8080", i)
			}
			c.eventAllow = append(c.eventAllow, prefix)
		}
	}
	if err := loadMaintenance(getenv, &c); err != nil {
		return config{}, err
	}
	for _, v := range []struct {
		name string
		to   *time.Duration
	}{{"MOTTE_COMPACTION_INTERVAL", &c.compactEvery}, {"MOTTE_COMPACTION_GRACE", &c.compactGrace}} {
		if text := getenv(v.name); text != "" {
			d, err := time.ParseDuration(text)
			if err != nil || d <= 0 {
				return config{}, errors.New(v.name + " must be a positive duration")
			}
			*v.to = d
		}
	}
	if minGrace := max(2*store.MaxReadLifetime, trigram.DefaultDeadline+trigram.MaxClockSkew); c.compactGrace != 0 && c.compactGrace < minGrace {
		return config{}, errors.New("MOTTE_COMPACTION_GRACE must be at least " + minGrace.String() + ": twice the longest read that the service plans for (" + (2 * store.MaxReadLifetime).String() + "), and the deadline of a search index job with the clock skew that the service allows for (" + (trigram.DefaultDeadline + trigram.MaxClockSkew).String() + ")")
	}
	switch getenv("MOTTE_ENFORCE_IMPORT_GRANT_LIFE") {
	case "", "false":
	case "true":
		c.importBound = true
	default:
		return config{}, errors.New("MOTTE_ENFORCE_IMPORT_GRANT_LIFE must be true or false")
	}
	switch getenv("MOTTE_SMALL_COMMIT") {
	case "", "off":
	case "on":
		c.smallCommit = true
	default:
		return config{}, errors.New("MOTTE_SMALL_COMMIT must be on or off")
	}
	switch getenv("MOTTE_SEARCH") {
	case "", "off":
	case "on":
		c.search = true
	default:
		return config{}, errors.New("MOTTE_SEARCH must be on or off")
	}
	switch getenv("MOTTE_HISTORY_PACK") {
	case "", "off":
	case "on":
		c.historyPack = true
	default:
		return config{}, errors.New("MOTTE_HISTORY_PACK must be on or off")
	}
	switch getenv("MOTTE_LAND_NAMES") {
	case "", "off":
	case "on":
		c.landNames = true
	default:
		return config{}, errors.New("MOTTE_LAND_NAMES must be on or off")
	}
	switch getenv("MOTTE_NODE_KEYS") {
	case "", "off":
	case "on":
		c.nodeKeys = true
	default:
		return config{}, errors.New("MOTTE_NODE_KEYS must be on or off")
	}
	switch getenv("MOTTE_NATIVE_CONVERT") {
	case "", "off":
	case "on":
		c.convert = true
	default:
		return config{}, errors.New("MOTTE_NATIVE_CONVERT must be on or off")
	}
	switch getenv("MOTTE_HISTORY") {
	case "", "off":
	case "on":
		c.history = true
	default:
		return config{}, errors.New("MOTTE_HISTORY must be on or off")
	}
	native, err := parseNative(getenv("MOTTE_NATIVE_PACK"))
	if err != nil {
		return config{}, err
	}
	c.native = native
	c.searchScratch = getenv("MOTTE_SEARCH_SCRATCH")
	if text := getenv("MOTTE_SEARCH_SCRATCH_MIB"); text != "" {
		n, err := strconv.Atoi(text)
		if err != nil || n <= 0 {
			return config{}, errors.New("MOTTE_SEARCH_SCRATCH_MIB must be a positive number of MiB")
		}
		c.searchScratchMiB = n
	}
	if text := getenv("MOTTE_WALK_REFS"); text != "" {
		c.walkRefs = []string{}
		for _, r := range strings.Split(text, ",") {
			if r = strings.TrimSpace(r); r != "" && r != "off" {
				c.walkRefs = append(c.walkRefs, r)
			}
		}
	}
	c.rangeCacheMiB = store.DefaultRangeCacheBytes >> 20
	if text := getenv("MOTTE_RANGE_CACHE_MIB"); text != "" {
		n, err := strconv.Atoi(text)
		if err != nil || n < 0 || n > 4096 {
			return config{}, errors.New("MOTTE_RANGE_CACHE_MIB must be a number of MiB from 0 to 4096")
		}
		c.rangeCacheMiB = n
	}
	for _, v := range []struct {
		name string
		to   *int
	}{{"MOTTE_LAYER_ROWS", &c.layerRows}, {"MOTTE_LAYER_GIB", &c.layerGiB}} {
		if text := getenv(v.name); text != "" {
			n, err := strconv.Atoi(text)
			if err != nil || n < 1 || n > 1<<20 {
				return config{}, errors.New(v.name + " must be a number from 1 to 1048576")
			}
			*v.to = n
		}
	}
	if text := getenv("MOTTE_LAYER_AGE"); text != "" {
		d, err := time.ParseDuration(text)
		if err != nil || d <= 0 {
			return config{}, errors.New("MOTTE_LAYER_AGE must be a positive duration")
		}
		c.layerAge = d
	}
	if c.pprof = getenv("MOTTE_PPROF"); c.pprof != "" && c.pprof == c.listen {
		return config{}, errors.New("MOTTE_PPROF needs an address other than MOTTE_LISTEN")
	}
	if c.metrics = getenv("MOTTE_METRICS"); c.metrics != "" && (c.metrics == c.listen || c.metrics == c.pprof) {
		return config{}, errors.New("MOTTE_METRICS needs an address other than MOTTE_LISTEN and MOTTE_PPROF")
	}
	for _, b := range bucketBackends {
		for _, v := range b.vars {
			if b.kind != c.bucketKind && getenv(v) != "" {
				return config{}, errors.New(v + " needs MOTTE_BUCKET_KIND=" + b.kind)
			}
		}
	}
	hedge, err := loadHedge(getenv, &c)
	if err != nil {
		return config{}, err
	}
	c.hedge = hedge
	for _, r := range removedVariables {
		if getenv(r.name) != "" {
			c.warnings = append(c.warnings, r.name+" is no longer read: "+r.use)
		}
	}
	keys, err := parseKeys(getenv("MOTTE_TRUSTED_KEYS"))
	if err != nil {
		return config{}, err
	}
	c.keys = keys
	if c.audience = getenv("MOTTE_AUDIENCE"); c.audience != "" && !homeURL(c.audience) {
		return config{}, errors.New("MOTTE_AUDIENCE must be an https url, or an http url of a loopback address, with no user, query or fragment")
	}
	if c.homes, err = parseHomes(getenv("MOTTE_HOMES")); err != nil {
		return config{}, err
	}
	if c.oidc, c.oidcRules, err = loadOIDC(getenv); err != nil {
		return config{}, err
	}
	c.tlsCert, c.tlsKey = getenv("MOTTE_TLS_CERT"), getenv("MOTTE_TLS_KEY")
	if (c.tlsCert == "") != (c.tlsKey == "") {
		return config{}, errors.New("MOTTE_TLS_CERT and MOTTE_TLS_KEY go together")
	}
	return c, nil
}

// removedVariables are the variables of earlier releases that nothing reads now.
var removedVariables = []struct{ name, use string }{
	{"MOTTE_GCS_CLIENTS", "the pool of 8 clients is fixed, and MOTTE_GCS_HEDGE is on or off"},
	{"MOTTE_GCS_HEDGE_MIN", "the hedge delays are fixed; MOTTE_GCS_HEDGE is on or off"},
	{"MOTTE_GCS_HEDGE_MAX", "the hedge delays are fixed; MOTTE_GCS_HEDGE is on or off"},
	{"MOTTE_PPROF_CONTENTION", "MOTTE_PPROF always serves the mutex and block profiles"},
}

// loadHedge reads MOTTE_GCS_HEDGE. Hedging is on by default. A number from an earlier release, a percent, is read as
// off for 0 and as on for the rest, with a warning, and never stops the server.
const compactionRemovedIn = "0.53"

func loadMaintenance(getenv func(string) string, c *config) error {
	c.maintenance = true
	switch getenv("MOTTE_MAINTENANCE") {
	case "", "on":
	case "pause":
		c.maintenance = false
	default:
		return errors.New("MOTTE_MAINTENANCE must be on or pause")
	}
	if old := getenv("MOTTE_COMPACTION"); old != "" {
		if old != "true" && old != "false" {
			return errors.New("MOTTE_COMPACTION must be true or false")
		}
		text := "MOTTE_COMPACTION is deprecated and is read until release " + compactionRemovedIn + ": use MOTTE_MAINTENANCE=on or MOTTE_MAINTENANCE=pause"
		if getenv("MOTTE_MAINTENANCE") != "" {
			text += "; MOTTE_MAINTENANCE is set, so MOTTE_COMPACTION is ignored"
		} else {
			c.maintenance = old == "true"
		}
		c.warnings = append(c.warnings, text)
	}
	c.maintWorkers = 2
	if text := getenv("MOTTE_MAINTENANCE_WORKERS"); text != "" {
		n, err := strconv.Atoi(text)
		if err != nil || n < 1 {
			return errors.New("MOTTE_MAINTENANCE_WORKERS must be a positive number")
		}
		c.maintWorkers = n
	}
	if text := getenv("MOTTE_MAINTENANCE_STEP"); text != "" {
		d, err := time.ParseDuration(text)
		if err != nil || d <= 0 {
			return errors.New("MOTTE_MAINTENANCE_STEP must be a positive duration")
		}
		c.maintStep = d
	}
	return nil
}

func loadHedge(getenv func(string) string, c *config) (bool, error) {
	text := getenv("MOTTE_GCS_HEDGE")
	switch text {
	case "", "on":
		return true, nil
	case "off":
		return false, nil
	}
	n, err := strconv.Atoi(text)
	if err != nil {
		return false, errors.New("MOTTE_GCS_HEDGE must be on or off")
	}
	c.warnings = append(c.warnings, "MOTTE_GCS_HEDGE is no longer a percent: use on or off; "+text+" is read as "+map[bool]string{true: "on", false: "off"}[n != 0])
	return n != 0, nil
}

func loadOIDC(getenv func(string) string) (*oidc.Config, identity.Rules, error) {
	issuer := getenv("MOTTE_OIDC_ISSUER")
	if issuer == "" {
		for _, k := range []string{"AUDIENCE", "RULES", "KEYS_URL", "HEADER", "CLAIM", "ALGS"} {
			if getenv("MOTTE_OIDC_"+k) != "" {
				return nil, nil, errors.New("MOTTE_OIDC_* variables need MOTTE_OIDC_ISSUER")
			}
		}
		return nil, nil, nil
	}
	cfg := &oidc.Config{Issuer: issuer, Audience: getenv("MOTTE_OIDC_AUDIENCE"), KeysURL: getenv("MOTTE_OIDC_KEYS_URL"),
		Header: getenv("MOTTE_OIDC_HEADER"), Claim: getenv("MOTTE_OIDC_CLAIM")}
	if algs := getenv("MOTTE_OIDC_ALGS"); algs != "" {
		cfg.Algs = strings.Split(algs, ",")
	}
	var rules identity.Rules
	if err := json.Unmarshal([]byte(getenv("MOTTE_OIDC_RULES")), &rules); err != nil || len(rules) == 0 {
		return nil, nil, errors.New("MOTTE_OIDC_RULES must be a non-empty JSON list")
	}
	if err := rules.Validate(); err != nil {
		return nil, nil, fmt.Errorf("MOTTE_OIDC_RULES: %w", err)
	}
	if _, err := oidc.New(*cfg); err != nil {
		return nil, nil, err
	}
	return cfg, rules, nil
}

var homeName = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,30}[a-z0-9])?$`)

func parseHomes(text string) (map[string]server.Home, error) {
	if text == "" {
		return nil, nil
	}
	var raw map[string]struct {
		URL     string `json:"url"`
		Kid     string `json:"kid"`
		KeyFile string `json:"key_file"`
	}
	if err := json.Unmarshal([]byte(text), &raw); err != nil {
		return nil, errors.New("MOTTE_HOMES must be a JSON object from a server name to url, kid and key_file")
	}
	homes := make(map[string]server.Home, len(raw))
	for name, h := range raw {
		if !homeName.MatchString(name) || h.Kid == "" {
			return nil, fmt.Errorf("MOTTE_HOMES entry %q needs a name of at most 32 lowercase letters, digits and inner hyphens, and a kid", name)
		}
		if !homeURL(h.URL) {
			return nil, fmt.Errorf("MOTTE_HOMES entry %q needs an https url, or an http url of a loopback address, with no user, query or fragment", name)
		}
		signer, err := loadSigner(h.KeyFile, h.Kid)
		if err != nil {
			return nil, fmt.Errorf("MOTTE_HOMES entry %q: %w", name, err)
		}
		homes[name] = server.Home{URL: h.URL, Signer: signer}
	}
	return homes, nil
}

func homeURL(text string) bool {
	u, err := url.Parse(text)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return false
	}
	ip := net.ParseIP(u.Hostname())
	return u.Scheme == "https" || u.Scheme == "http" && ip != nil && ip.IsLoopback()
}

func parseKeys(text string) ([]grant.Key, error) {
	var raw []struct {
		Kid    string        `json:"kid"`
		Key    string        `json:"key"`
		Scopes []grant.Scope `json:"scopes"`
	}
	if err := json.Unmarshal([]byte(text), &raw); err != nil || len(raw) == 0 {
		return nil, errors.New("MOTTE_TRUSTED_KEYS must be a non-empty JSON list")
	}
	keys := make([]grant.Key, len(raw))
	for i, k := range raw {
		if k.Kid == "" || len(k.Scopes) == 0 {
			return nil, fmt.Errorf("MOTTE_TRUSTED_KEYS entry %d needs a kid, a key and scopes", i)
		}
		pub, err := signing.ParsePublic(k.Key)
		if err != nil {
			return nil, fmt.Errorf("MOTTE_TRUSTED_KEYS entry %d (kid %q): %w", i, k.Kid, err)
		}
		for _, sc := range k.Scopes {
			if !sc.Valid() {
				return nil, fmt.Errorf("MOTTE_TRUSTED_KEYS entry %d has the unknown scope %q", i, sc)
			}
		}
		keys[i] = grant.Key{Kid: k.Kid, Public: pub, Scopes: k.Scopes}
	}
	return keys, nil
}

func getenv(k string) string { return os.Getenv(k) }

func parseNative(text string) (func(store.Repo) bool, error) {
	bad := errors.New("MOTTE_NATIVE_PACK must be off, on, or repos: and a comma-separated list of repositories")
	switch list, ok := strings.CutPrefix(text, "repos:"); {
	case text == "" || text == "off":
		return nil, nil
	case text == "on":
		return func(store.Repo) bool { return true }, nil
	case !ok:
		return nil, bad
	default:
		set := map[store.Repo]bool{}
		for item := range strings.SplitSeq(list, ",") {
			r, err := store.ParseRepo(item)
			if err != nil {
				return nil, fmt.Errorf("%w: %q: %v", bad, item, err)
			}
			set[r] = true
		}
		return func(r store.Repo) bool { return set[r] }, nil
	}
}
