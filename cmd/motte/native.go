package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"

	"go.majorcontext.com/motte/internal/store"
)

func runNativeLayers(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	if len(args) != 0 {
		fmt.Fprintln(stderr, "usage: motte native-layers")
		return 2
	}
	c, err := loadConfig(getenv)
	if err != nil {
		fmt.Fprintln(stderr, "motte native-layers:", err)
		return 2
	}
	c.log = slog.New(slog.NewTextHandler(stderr, nil))
	m, closeMeta, err := openMeta(ctx, c)
	if err != nil {
		fmt.Fprintln(stderr, "motte native-layers:", err)
		return 2
	}
	defer closeMeta()
	repos, err := store.NativeRepos(ctx, m)
	if err != nil {
		fmt.Fprintln(stderr, "motte native-layers:", err)
		return 2
	}
	for _, r := range repos {
		fmt.Fprintf(stdout, "%s\t%d\n", r.Repo, r.Layers)
	}
	if len(repos) > 0 {
		return 1
	}
	return 0
}
