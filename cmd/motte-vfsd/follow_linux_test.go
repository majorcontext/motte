//go:build linux

package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
)

func TestAFollowerNeedsATakeoverAndAProvedOwner(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name     string
		takeover bool
		proof    *store.OwnerProof
		proves   int
		follow   bool
	}{
		{"no takeover", false, &store.OwnerProof{PID: 7}, 0, false},
		{"no owner is proved", true, nil, 1, false},
		{"the answering process holds the lock", true, &store.OwnerProof{PID: 7}, 1, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cfg := lower.Config{CacheDir: filepath.Join(t.TempDir(), "cache")}
			proves := 0
			e := followEnv{
				prove:   func(string) *store.OwnerProof { proves++; return c.proof },
				scratch: store.NewFollowerScratch,
				open: func(_ context.Context, got lower.Config) (*lower.VFS, error) {
					if (got.CacheScratch != "") != c.follow {
						t.Errorf("scratch %q, follow %v", got.CacheScratch, c.follow)
					}
					if got.CacheScratch != "" {
						if _, err := os.Stat(got.CacheScratch); err != nil {
							t.Error(err)
						}
					}
					return nil, nil
				},
			}
			_, proof, err := newLowerFollowing(t.Context(), cfg, c.takeover, e)
			if err != nil || (proof != nil) != c.follow || proves != c.proves {
				t.Fatalf("proof %v, proves %d, error %v", proof, proves, err)
			}
		})
	}
}
