// Command motte-loadtest builds a synthetic large repository in a motte service and drives concurrent clients against it.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/cmd/motte-loadtest/baseline"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/signing"
)

const usage = `usage: motte-loadtest gen|run|serve|bench|baseline|maintbench|burst [flags]
  gen    build a repository of -objects objects and write its manifest and samples to -out
  run    drive the clients of -mix, or the agents of -scenario agents, against the repository of -out and print a report
  serve  run a local service on a filesystem bucket and SQLite, with -latency added to each bucket read
  maintbench  run a service in this process with a bucket that adds -latency to every call, land at a steady rate, and report land latency, layers, packs and walk reads
  bench  run a service, PostgreSQL and the load client in containers of this host on a real bucket, alone or as A/B pairs
  burst  start many workspaces on nodes with empty caches in a short time beside small requests, and report the waits
  baseline  record the baselines of the native read, write, land, maintenance and delete paths on a local service with injected bucket latency`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "gen":
		err = runGen(ctx, os.Args[2:])
	case "run":
		err = runLoad(ctx, os.Args[2:])
	case "serve":
		err = runServe(ctx, os.Args[2:])
	case "baseline":
		err = baseline.Run(ctx, os.Args[2:])
	case "bench":
		err = runBench(ctx, os.Args[2:])
	case "burst":
		err = runBurst(ctx, os.Args[2:])
	case "burst-node":
		err = runBurstNode(ctx, os.Stdin, os.Stdout)
	case "maintbench":
		err = runMaintBench(ctx, os.Args[2:])
	default:
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "motte-loadtest:", err)
		os.Exit(1)
	}
}

type signer struct {
	s    grant.Signer
	repo string
}

func loadSigner(keyFile, kid string) (grant.Signer, error) {
	raw, err := os.ReadFile(keyFile)
	if err != nil {
		return grant.Signer{}, err
	}
	priv, err := signing.ParsePrivate(string(raw))
	if err != nil {
		return grant.Signer{}, fmt.Errorf("key file %s: kid %q: %w", keyFile, kid, err)
	}
	return grant.Signer{Kid: kid, Key: priv}, nil
}

func (g signer) mint(scope grant.Scope) string {
	c := grant.Claims{Scope: scope, Repo: g.repo, Exp: time.Now().Add(grant.MaxLife(scope)).Unix()}
	if scope == grant.ScopeMerge {
		c.Refs = []string{"*"}
	}
	tok, err := g.s.Mint(c)
	if err != nil {
		panic(err)
	}
	return tok
}

func (g signer) source(scope grant.Scope) func() string {
	return func() string { return g.mint(scope) }
}

// nodeClient returns a client with the node grant of workspace ws at epoch, as the workspace daemon holds it.
func (g signer) nodeClient(url, ws string, epoch uint64) *client.Client {
	node := func(context.Context) (string, error) {
		return g.s.Mint(grant.Claims{Scope: grant.ScopeNode, WS: ws, Epoch: epoch, Repo: g.repo, Exp: time.Now().Add(grant.NodeLife).Unix()})
	}
	return client.New(url, node, client.WithBudget(2*time.Minute), client.WithHTTPClient(sharedHTTP))
}

func (g signer) client(url string, scope grant.Scope) *client.Client {
	return client.New(url, func(context.Context) (string, error) { return g.mint(scope), nil }, client.WithBudget(2*time.Minute), client.WithHTTPClient(sharedHTTP))
}

// Manifest describes a generated repository for the run phase.
type Manifest struct {
	Repo        string  `json:"repo"`
	Path        string  `json:"path"`
	Tip         string  `json:"tip"`
	Objects     int     `json:"objects"`
	Commits     int     `json:"commits"`
	Files       int     `json:"files"`
	Fanout      int     `json:"fanout"`
	Depth       int     `json:"depth"`
	Leaf        int     `json:"leaf"`
	Packs       int     `json:"packs"`
	PackBytes   int64   `json:"pack_bytes"`
	GenSeconds  float64 `json:"gen_seconds"`
	ImportSec   float64 `json:"import_seconds"`
	BlobMedian  int     `json:"blob_median"`
	Shape       string  `json:"shape,omitempty"`
	Content     string  `json:"content,omitempty"`
	Dirs        int     `json:"dirs,omitempty"`
	LinesMedian float64 `json:"lines_median,omitempty"`
}

func readManifest(dir string) (Manifest, error) {
	var m Manifest
	raw, err := os.ReadFile(dir + "/manifest.json")
	if err != nil {
		return m, err
	}
	return m, json.Unmarshal(raw, &m)
}

// Sample is a sampled object of the repository.
type Sample struct {
	Kind byte
	SHA  string
	Seq  int
}

func readSamples(dir string) ([]Sample, error) {
	raw, err := os.ReadFile(dir + "/samples.txt")
	if err != nil {
		return nil, err
	}
	var out []Sample
	for _, l := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		var s Sample
		var kind string
		if _, err := fmt.Sscanf(l, "%s %s %d", &kind, &s.SHA, &s.Seq); err != nil {
			return nil, err
		}
		s.Kind = kind[0]
		out = append(out, s)
	}
	return out, nil
}

var sharedHTTP = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 256, IdleConnTimeout: 30 * time.Second}}
