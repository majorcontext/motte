package server_test

import (
	"context"
	"errors"
	"go.majorcontext.com/motte/internal/server/servertest"
	"go.majorcontext.com/motte/internal/testhook"
	"strings"
	"sync"
	"testing"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/testserver"
)

const keptWalkSuffix = ".1000.4194304"

func keptWalks(t *testing.T, st testhook.Stack) []string {
	t.Helper()
	st.Settle()
	names, err := st.Bucket.List(context.Background(), "", "", 10000)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, n := range names {
		if i := strings.Index(n, "/walks/"); i >= 0 && strings.HasSuffix(n, keptWalkSuffix) {
			out = append(out, strings.TrimSuffix(n[i+len("/walks/"):], keptWalkSuffix))
		}
	}
	return out
}

func TestAMoveOfTheDefaultBranchKeepsTheWalkOfTheNewTipOnEveryRoute(t *testing.T) {
	eachBackend(t, func(t *testing.T, l *landEnv) {
		ctx := context.Background()
		var o objSet
		c1 := o.commit(map[string]string{"a": "1"}, "", "one", l.root)
		c2 := o.commit(map[string]string{"a": "2"}, "", "two", c1)
		c3 := o.commit(map[string]string{"a": "3"}, "", "three", c2)
		o.upload(t, l.env, l.repo)

		if _, err := l.merge.SwapRef(ctx, "main", 1, c1); err != nil {
			t.Fatal(err)
		}
		if got := keptWalks(t, l.Stack); !strings.Contains(strings.Join(got, " "), c1) {
			t.Fatalf("after a swap of main to %s the kept walks are %v", c1, got)
		}
		if _, err := l.land(l.merge, "main", c1, c2); err != nil {
			t.Fatal(err)
		}
		if got := keptWalks(t, l.Stack); !strings.Contains(strings.Join(got, " "), c2) {
			t.Fatalf("after a land of %s the kept walks are %v", c2, got)
		}
		if _, err := l.merge.SwapRef(ctx, "feature", 0, c3); err != nil {
			t.Fatal(err)
		}
		if got := keptWalks(t, l.Stack); strings.Contains(strings.Join(got, " "), c3) {
			t.Fatalf("a move of a ref that is not the default branch kept a walk: %v", got)
		}
	})
}

func TestAFailedPrecomputeNeverFailsTheMoveOfTheRef(t *testing.T) {
	t.Parallel()
	for name, start := range map[string]backend{
		"sqlite": func(t testing.TB) *testserver.Server {
			return testserver.Start(t, testserver.WithFaults(failWalkCreate))
		},
		"postgres": func(t testing.TB) *testserver.Server {
			return testserver.Start(t, testserver.WithPostgres(""), testserver.WithFaults(failWalkCreate))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newLandEnv(t, newEnvOn(t, start))
			var o objSet
			c1 := o.commit(map[string]string{"a": "1"}, "", "one", l.root)
			o.upload(t, l.env, l.repo)
			if _, err := l.merge.SwapRef(context.Background(), "main", 1, c1); err != nil {
				t.Fatalf("a swap of main whose walk cannot be kept: %v", err)
			}
			if got := keptWalks(t, l.Stack); len(got) != 0 {
				t.Fatalf("kept %v although every create of a walk failed", got)
			}
		})
	}
}

var failWalkCreate = testserver.Faults{BucketCreate: func(_ context.Context, key string) error {
	if strings.Contains(key, "/walks/") {
		return errors.New("the bucket refuses")
	}
	return nil
}}

func TestAGitPushOfTheDefaultBranchKeepsTheWalkOfTheNewTip(t *testing.T) {
	t.Parallel()
	g := servertest.NewGitEnvOn(t, sqliteBackend)
	writer := g.Clone(g.WriteGrant(t, g.Text))
	g.Commit(writer, "a.txt", "a")
	g.Git(writer, true, "push", "-q", "origin", "HEAD:main")
	head := g.Head(writer)
	if got := keptWalks(t, g.Stack); !strings.Contains(strings.Join(got, " "), head) {
		t.Fatalf("after a push of main to %s the kept walks are %v", head, got)
	}
}

func TestAWalkOfABranchReadsTheKeptWalkOfTheDefaultBranch(t *testing.T) {
	t.Parallel()
	var read sync.Map
	l := newLandEnv(t, newEnvOn(t, func(t testing.TB) *testserver.Server {
		return testserver.Start(t, testserver.WithReplicas(1), testserver.WithFaults(testserver.Faults{BucketGet: func(_ context.Context, key string) error {
			read.Store(key[strings.LastIndex(key, "/")+1:], true)
			return nil
		}}))
	}))
	var o objSet
	base := o.commit(map[string]string{"a": "1"}, "", "one", l.root)
	tip := o.commit(map[string]string{"a": "2"}, "", "two", base)
	branch := o.commit(map[string]string{"b": "1"}, "", "own", base)
	o.upload(t, l.env, l.repo)
	if _, err := l.merge.SwapRef(t.Context(), "main", 1, tip); err != nil {
		t.Fatal(err)
	}
	l.Settle()
	cold := client.New(l.Replicas[0], client.StaticGrant(l.ReadGrant(t, l.repo)), client.WithBudget(0))
	walk, err := cold.CommitWalk(t.Context(), branch, 1000)
	if err != nil || len(walk) != 3 {
		t.Fatalf("walk: %d commits, %v", len(walk), err)
	}
	if _, ok := read.Load(tip + keptWalkSuffix); !ok {
		t.Error("a walk of a branch on a service with empty caches did not look at the kept walk of the default branch")
	}
}
