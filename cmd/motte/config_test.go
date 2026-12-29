package main

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/signing"
)

func TestParseKeysRefusesAnUnknownScope(t *testing.T) {
	t.Parallel()
	key := publicKeyText(t)
	for scopes, ok := range map[string]bool{`["node","operator"]`: true, `["read","write"]`: true, `["merge"]`: true, `["bind","node-key"]`: true, `["node","admin"]`: false, `["Node"]`: false} {
		_, err := parseKeys(`[{"kid":"k","key":"` + key + `","scopes":` + scopes + `}]`)
		if (err == nil) != ok {
			t.Errorf("scopes %s: error = %v, want ok = %v", scopes, err, ok)
		}
	}
}

func TestLoadConfigChoosesBackendsAndRefusesUnknownOnes(t *testing.T) {
	t.Parallel()
	keys := `[{"kid":"k","key":"` + publicKeyText(t) + `","scopes":["node"]}]`
	rangeCacheMiB := map[string]int{"postgres by default": 256, "range cache set": 512}
	walkRefs := map[string][]string{"postgres by default": nil, "walk refs set": {"main", "dev"}, "walk refs off": {}}
	hedge := map[string]bool{"postgres by default": true, "hedge on": true, "hedge off": false, "hedge old percent": true, "hedge old zero": false}
	history := map[string]bool{"history on": true, "history pack on": false, "postgres by default": false}
	warned := map[string]int{"gcs clients set": 1, "hedge old percent": 1, "hedge old zero": 1, "hedge delays set": 2, "pprof contention set": 1}
	for name, c := range map[string]struct {
		env map[string]string
		ok  bool
	}{
		"postgres by default":  {map[string]string{"MOTTE_DATABASE_URL": "postgres://x", "MOTTE_BUCKET_KIND": "gcs", "MOTTE_BUCKET": "b"}, true},
		"sqlite and fs":        {map[string]string{"MOTTE_META": "sqlite", "MOTTE_SQLITE_PATH": "m.db", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d"}, true},
		"d1 and fs":            {map[string]string{"MOTTE_META": "d1", "MOTTE_D1_URL": "https://p.example", "MOTTE_D1_TOKEN": "t", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d"}, true},
		"d1 needs a token":     {map[string]string{"MOTTE_META": "d1", "MOTTE_D1_URL": "https://p.example", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d"}, false},
		"sqlite needs a path":  {map[string]string{"MOTTE_META": "sqlite", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d"}, false},
		"unknown meta":         {map[string]string{"MOTTE_META": "spanner", "MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d"}, false},
		"s3 with options":      {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "s3", "MOTTE_BUCKET": "d", "MOTTE_S3_ENDPOINT": "http://m:9000", "MOTTE_S3_PATH_STYLE": "true"}, true},
		"s3 variables need s3": {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "gcs", "MOTTE_BUCKET": "d", "MOTTE_S3_REGION": "auto"}, false},
		"bad path style":       {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "s3", "MOTTE_BUCKET": "d", "MOTTE_S3_PATH_STYLE": "yes"}, false},
		"unknown bucket kind":  {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "r2", "MOTTE_BUCKET": "d"}, false},
		"oidc on":              {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_OIDC_ISSUER": "https://t.example", "MOTTE_OIDC_AUDIENCE": "a", "MOTTE_OIDC_RULES": `[{"principals":["a@b"],"repos":["native:r"],"scope":"write"}]`}, true},
		"oidc never merges":    {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_OIDC_ISSUER": "https://t.example", "MOTTE_OIDC_AUDIENCE": "a", "MOTTE_OIDC_RULES": `[{"principals":["a@b"],"repos":["native:r"],"scope":"merge"}]`}, false},
		"oidc needs an issuer": {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_OIDC_AUDIENCE": "a"}, false},
		"tls needs both":       {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_TLS_CERT": "c.pem"}, false},
		"range cache set":      {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_RANGE_CACHE_MIB": "512"}, true},
		"import life on":       {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_ENFORCE_IMPORT_GRANT_LIFE": "true"}, true},
		"import life bad":      {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_ENFORCE_IMPORT_GRANT_LIFE": "yes"}, false},
		"walk refs set":        {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_WALK_REFS": "main, dev"}, true},
		"walk refs off":        {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_WALK_REFS": "off"}, true},
		"native on":            {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_NATIVE_PACK": "on"}, true},
		"native repos":         {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_NATIVE_PACK": "repos:native:repo_a,gh:o/n"}, true},
		"native bad":           {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_NATIVE_PACK": "maybe"}, false},
		"native no repos":      {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_NATIVE_PACK": "repos:"}, false},
		"native empty item":    {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_NATIVE_PACK": "repos:native:repo_a,"}, false},
		"native bad repo":      {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_NATIVE_PACK": "repos:bad"}, false},
		"search on":            {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_SEARCH": "on"}, true},
		"search bad":           {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_SEARCH": "yes"}, false},
		"history pack on":      {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_HISTORY_PACK": "on"}, true},
		"land names on":        {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_LAND_NAMES": "on"}, true},
		"event allow":          {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_EVENT_ALLOW": "10.0.0.0/8, fd00::/8"}, true},
		"event allow names":    {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_EVENT_ALLOW": "10.0.0.0/8,receiver.apps.svc.cluster.local, receiver.example.com:8080"}, true},
		"event allow URL":      {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_EVENT_ALLOW": "http://receiver.example.com"}, false},
		"event allow pattern":  {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_EVENT_ALLOW": "*.example.com"}, false},
		"event allow port":     {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_EVENT_ALLOW": "10.0.0.1:80"}, false},
		"event allow range":    {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_EVENT_ALLOW": "receiver.example.com:65536"}, false},
		"event allow empty":    {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_EVENT_ALLOW": "10.0.0.0/8,"}, false},
		"event allow address":  {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_EVENT_ALLOW": "10.0.0.1"}, false},
		"event allow host":     {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_EVENT_ALLOW": "10.0.0.1/8"}, false},
		"metrics apart":        {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_METRICS": ":9090"}, true},
		"metrics on listen":    {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_METRICS": ":8080"}, false},
		"metrics on pprof":     {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_METRICS": ":9090", "MOTTE_PPROF": ":9090"}, false},
		"node keys on":         {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_NODE_KEYS": "on"}, true},
		"node keys bad":        {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_NODE_KEYS": "yes"}, false},
		"land names bad":       {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_LAND_NAMES": "yes"}, false},
		"history pack bad":     {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_HISTORY_PACK": "yes"}, false},
		"native convert on":    {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_NATIVE_CONVERT": "on"}, true},
		"native convert bad":   {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_NATIVE_CONVERT": "yes"}, false},
		"history on":           {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_HISTORY": "on"}, true},
		"history bad":          {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_HISTORY": "yes"}, false},
		"search scratch":       {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_SEARCH_SCRATCH": "/s", "MOTTE_SEARCH_SCRATCH_MIB": "512"}, true},
		"search scratch bad":   {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_SEARCH_SCRATCH_MIB": "0"}, false},
		"layer caps set":       {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_LAYER_ROWS": "32", "MOTTE_LAYER_GIB": "64", "MOTTE_LAYER_AGE": "48h"}, true},
		"layer rows zero":      {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_LAYER_ROWS": "0"}, false},
		"layer age bad":        {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_LAYER_AGE": "soon"}, false},
		"range cache off":      {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_RANGE_CACHE_MIB": "0"}, true},
		"bad range cache size": {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_RANGE_CACHE_MIB": "-5"}, false},
		"gcs clients set":      {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_GCS_CLIENTS": "3"}, true},
		"hedge on":             {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "gcs", "MOTTE_BUCKET": "b", "MOTTE_GCS_HEDGE": "on"}, true},
		"hedge off":            {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "gcs", "MOTTE_BUCKET": "b", "MOTTE_GCS_HEDGE": "off"}, true},
		"hedge old percent":    {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "gcs", "MOTTE_BUCKET": "b", "MOTTE_GCS_HEDGE": "10"}, true},
		"hedge old zero":       {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "gcs", "MOTTE_BUCKET": "b", "MOTTE_GCS_HEDGE": "0"}, true},
		"hedge unknown word":   {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "gcs", "MOTTE_BUCKET": "b", "MOTTE_GCS_HEDGE": "maybe"}, false},
		"hedge delays set":     {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "gcs", "MOTTE_BUCKET": "b", "MOTTE_GCS_HEDGE_MIN": "5s", "MOTTE_GCS_HEDGE_MAX": "1s"}, true},
		"hedge needs gcs":      {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_GCS_HEDGE": "on"}, false},
		"pprof contention set": {map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_PPROF_CONTENTION": "1"}, true},
		"postgres needs a DSN": {map[string]string{"MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d"}, false},
	} {
		c.env["MOTTE_TRUSTED_KEYS"] = keys
		cfg, err := loadConfig(func(k string) string { return c.env[k] })
		if (err == nil) != c.ok {
			t.Errorf("%s: error = %v, want ok = %v", name, err, c.ok)
		}
		if name == "layer caps set" && (cfg.layerRows != 32 || cfg.layerGiB != 64 || cfg.layerAge != 48*time.Hour) {
			t.Errorf("layer caps = %d, %d, %v", cfg.layerRows, cfg.layerGiB, cfg.layerAge)
		}
		if want, ok := rangeCacheMiB[name]; ok && cfg.rangeCacheMiB != want {
			t.Errorf("%s: range cache = %d MiB, want %d", name, cfg.rangeCacheMiB, want)
		}
		if want, ok := walkRefs[name]; ok && !slices.Equal(cfg.walkRefs, want) {
			t.Errorf("%s: walk refs = %q, want %q", name, cfg.walkRefs, want)
		}
		if want, ok := hedge[name]; ok && cfg.hedge != want {
			t.Errorf("%s: hedge = %v, want %v", name, cfg.hedge, want)
		}
		if want, ok := history[name]; ok && cfg.history != want {
			t.Errorf("%s: history = %v, want %v", name, cfg.history, want)
		}
		if len(cfg.warnings) != warned[name] {
			t.Errorf("%s: warnings = %q, want %d", name, cfg.warnings, warned[name])
		}
	}
}

func TestEachBucketVariableNeedsItsOwnKind(t *testing.T) {
	t.Parallel()
	keys := `[{"kid":"k","key":"` + publicKeyText(t) + `","scopes":["node"]}]`
	for _, b := range bucketBackends {
		for _, v := range b.vars {
			for _, other := range bucketBackends {
				env := map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET": "d", "MOTTE_TRUSTED_KEYS": keys, "MOTTE_BUCKET_KIND": other.kind, v: "on"}
				if _, err := loadConfig(func(k string) string { return env[k] }); (err != nil) == (other.kind == b.kind) && v == "MOTTE_GCS_HEDGE" || other.kind != b.kind && err == nil {
					t.Errorf("%s with kind %s: error = %v", v, other.kind, err)
				}
			}
		}
	}
}

func TestBackendVariableErrorsKeepTheirMessages(t *testing.T) {
	t.Parallel()
	keys := `[{"kid":"k","key":"` + publicKeyText(t) + `","scopes":["node"]}]`
	for want, extra := range map[string]map[string]string{
		"MOTTE_S3_PATH_STYLE must be true or false":      {"MOTTE_BUCKET_KIND": "fs", "MOTTE_S3_PATH_STYLE": "yes"},
		"MOTTE_S3_* variables need MOTTE_BUCKET_KIND=s3": {"MOTTE_BUCKET_KIND": "fs", "MOTTE_S3_REGION": "auto"},
		"MOTTE_GCS_HEDGE needs MOTTE_BUCKET_KIND=gcs":    {"MOTTE_BUCKET_KIND": "fs", "MOTTE_GCS_HEDGE": "on"},
		"MOTTE_BUCKET_KIND must be gcs, s3 or fs":        {"MOTTE_BUCKET_KIND": "r2"},
		"MOTTE_DATABASE_URL is required":                 {"MOTTE_BUCKET_KIND": "fs", "MOTTE_DATABASE_URL": ""},
		"MOTTE_META must be postgres, sqlite or d1":      {"MOTTE_BUCKET_KIND": "fs", "MOTTE_META": "spanner"},
	} {
		env := map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET": "d", "MOTTE_TRUSTED_KEYS": keys}
		for k, v := range extra {
			env[k] = v
		}
		if _, err := loadConfig(func(k string) string { return env[k] }); err == nil || err.Error() != want {
			t.Errorf("error = %v, want %q", err, want)
		}
	}
}

func TestLoadConfigRefusesATrustedKeyThatIsNotAnMLDSA65PublicKey(t *testing.T) {
	t.Parallel()
	want := `MOTTE_TRUSTED_KEYS entry 0 (kid "old"): signing: not an ML-DSA-65 public key; make one with ` + "`motte keygen`"
	env := map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET": "d", "MOTTE_BUCKET_KIND": "fs", "MOTTE_TRUSTED_KEYS": `[{"kid":"old","key":"` + strings.Repeat("A", 43) + `=","scopes":["node"]}]`}
	if _, err := loadConfig(func(k string) string { return env[k] }); err == nil || err.Error() != want {
		t.Errorf("error = %v, want %q", err, want)
	}
}

func publicKeyText(t *testing.T) string {
	t.Helper()
	k, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return k.Public().String()
}

func TestMaintenanceVariablesAndTheDeprecatedCompactionName(t *testing.T) {
	t.Parallel()
	keys := `[{"kid":"k","key":"` + publicKeyText(t) + `","scopes":["node"]}]`
	for name, c := range map[string]struct {
		env      map[string]string
		ok       bool
		on       bool
		warnings int
	}{
		"on by default":              {map[string]string{}, true, true, 0},
		"on":                         {map[string]string{"MOTTE_MAINTENANCE": "on"}, true, true, 0},
		"pause":                      {map[string]string{"MOTTE_MAINTENANCE": "pause"}, true, false, 0},
		"unknown word":               {map[string]string{"MOTTE_MAINTENANCE": "true"}, false, false, 0},
		"old true":                   {map[string]string{"MOTTE_COMPACTION": "true"}, true, true, 1},
		"old false":                  {map[string]string{"MOTTE_COMPACTION": "false"}, true, false, 1},
		"old bad":                    {map[string]string{"MOTTE_COMPACTION": "yes"}, false, false, 0},
		"new name wins over the old": {map[string]string{"MOTTE_MAINTENANCE": "pause", "MOTTE_COMPACTION": "true"}, true, false, 1},
		"workers":                    {map[string]string{"MOTTE_MAINTENANCE_WORKERS": "4"}, true, true, 0},
		"workers zero":               {map[string]string{"MOTTE_MAINTENANCE_WORKERS": "0"}, false, false, 0},
		"step":                       {map[string]string{"MOTTE_MAINTENANCE_STEP": "3s"}, true, true, 0},
		"step not a duration":        {map[string]string{"MOTTE_MAINTENANCE_STEP": "3"}, false, false, 0},
	} {
		env := map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_TRUSTED_KEYS": keys}
		maps.Copy(env, c.env)
		cfg, err := loadConfig(func(k string) string { return env[k] })
		if (err == nil) != c.ok {
			t.Errorf("%s: error = %v, want ok = %v", name, err, c.ok)
			continue
		}
		if err == nil && (cfg.maintenance != c.on || len(cfg.warnings) != c.warnings) {
			t.Errorf("%s: maintenance = %v, warnings = %q, want %v and %d", name, cfg.maintenance, cfg.warnings, c.on, c.warnings)
		}
		if err == nil && c.warnings > 0 && !strings.Contains(cfg.warnings[0], "0.53") {
			t.Errorf("%s: the warning does not name the removal release: %q", name, cfg.warnings[0])
		}
	}
}

func TestTheGraceOfRetiredFilesIsAtLeastTwiceTheLongestRead(t *testing.T) {
	t.Parallel()
	keys := `[{"kid":"k","key":"` + publicKeyText(t) + `","scopes":["node"]}]`
	for grace, ok := range map[string]bool{"": true, "1h": true, "20m": true, "19m59s": false, "1s": false} {
		env := map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_TRUSTED_KEYS": keys, "MOTTE_COMPACTION_GRACE": grace}
		if _, err := loadConfig(func(k string) string { return env[k] }); (err == nil) != ok {
			t.Errorf("grace %q: error = %v, want ok = %v", grace, err, ok)
		}
	}
}

func TestTheAudienceIsAURLOfAServer(t *testing.T) {
	t.Parallel()
	keys := `[{"kid":"k","key":"` + publicKeyText(t) + `","scopes":["node"]}]`
	for audience, ok := range map[string]bool{"": true, "https://m.example/x": true, "http://m.example": false, "m.example": false} {
		env := map[string]string{"MOTTE_DATABASE_URL": "x", "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": "d", "MOTTE_TRUSTED_KEYS": keys, "MOTTE_AUDIENCE": audience}
		if c, err := loadConfig(func(k string) string { return env[k] }); (err == nil) != ok || ok && c.audience != audience {
			t.Errorf("audience %q = %q, %v, want ok = %v", audience, c.audience, err, ok)
		}
	}
}

func TestNativeWritesSelectTheListedRepositories(t *testing.T) {
	t.Parallel()
	on, err := parseNative("repos:native:repo_a,gh:o/n")
	a, _ := store.ParseRepo("native:repo_a")
	b, _ := store.ParseRepo("native:repo_b")
	if off, _ := parseNative("off"); err != nil || !on(a) || on(b) || off != nil {
		t.Errorf("selection of repo_a %v, of repo_b %v, off %v, %v", on(a), on(b), off != nil, err)
	}
}

func TestParseHomesRefusesAMalformedEntry(t *testing.T) {
	t.Parallel()
	priv, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	pem, err := priv.PEM()
	if err != nil {
		t.Fatal(err)
	}
	key := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(key, pem, 0o600); err != nil {
		t.Fatal(err)
	}
	entry := func(name, url, kid, file string) string {
		return fmt.Sprintf(`{%q:{"url":%q,"kid":%q,"key_file":%q}}`, name, url, kid, file)
	}
	for text, ok := range map[string]bool{
		"": true,
		entry("east-1", "https://m.example", "k", key):                true,
		entry("east", "http://127.0.0.1:8080", "k", key):              true,
		entry("east", "http://m.example", "k", key):                   false,
		entry("east", "http://localhost:8080", "k", key):              false,
		entry("east", "https://u:p@m.example", "k", key):              false,
		entry("east", "https://m.example?a=b", "k", key):              false,
		entry("east", "", "k", key):                                   false,
		entry("east-", "https://m.example", "k", key):                 false,
		entry("East", "https://m.example", "k", key):                  false,
		entry(strings.Repeat("a", 33), "https://m.example", "k", key): false,
		entry("east", "https://m.example", "", key):                   false,
		entry("east", "https://m.example", "k", key+"-none"):          false,
		`[]`: false,
	} {
		homes, err := parseHomes(text)
		if (err == nil) != ok {
			t.Errorf("parseHomes(%s) = %v, want ok = %v", text, err, ok)
		}
		for _, h := range homes {
			if h.Signer.Kid != "k" || h.Signer.Key == nil {
				t.Errorf("parseHomes(%s) has the signer %+v", text, h.Signer.Kid)
			}
		}
	}
}
