package store

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/treeindex"
	"go.majorcontext.com/motte/meta"
)

const (
	walkMagic = "MWK2"
	// walkHeader is the magic, the creation time, the length of the whole object and the reason that the walk stopped.
	walkHeader = 4 + 8 + 8 + 1
	// walkFirstRead is what a lookup reads of a kept walk before it knows the length of the object.
	walkFirstRead = 1 << 20
	// walkMaxObject bounds a kept walk: the byte bound of a walk, one first commit, and the framing.
	walkMaxObject = 20 << 20
	// walkCacheBytes bounds what the service keeps of walks in memory, entries included, and walkCacheEntryMax what one
	// entry may charge.
	walkCacheBytes    = 32 << 20
	walkCacheEntryMax = 8 << 20
	walkEntryCost     = 128
	walkMemoMax       = 32
	walkKeepers       = 2
	walkPrunePages    = 10
	walkPruneRepos    = 1024
	walkMemoAge       = 7 * 24 * time.Hour
	keptPruneWait     = time.Hour
)

// The reasons that a walk stopped.
const (
	stopDone  byte = iota // no commit was left to read
	stopLimit             // the limit of commits was reached
	stopBytes             // the next commit would have passed the byte bound
)

type walkCacheKey struct{ key string }

// walkAnswer is a walk. When the walk stopped at the byte bound before a commit, boundary is that commit.
type walkAnswer struct {
	commits  []RawCommit
	stop     byte
	boundary []byte
}

func walkKey(repo Repo, sha gitpack.SHA, limit int, maxBytes int64) (string, error) {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s/walks/%s.%d.%d", prefix, sha, limit, maxBytes), nil
}

func walkBytes(commits []RawCommit) int64 {
	var n int64
	for _, c := range commits {
		n += int64(len(c.Data))
	}
	return n
}

func encodeWalk(a walkAnswer, at time.Time) []byte {
	size := walkHeader + 10*(2+len(a.commits)) + len(a.boundary) + int(walkBytes(a.commits))
	out := make([]byte, 0, size)
	out = append(out, walkMagic...)
	out = binary.BigEndian.AppendUint64(out, uint64(at.UnixNano()))
	out = binary.BigEndian.AppendUint64(out, 0)
	out = append(out, a.stop)
	out = binary.AppendUvarint(out, uint64(len(a.boundary)))
	out = append(out, a.boundary...)
	out = binary.AppendUvarint(out, uint64(len(a.commits)))
	for _, c := range a.commits {
		out = binary.AppendUvarint(out, uint64(len(c.Data)))
		out = append(out, c.Data...)
	}
	binary.BigEndian.PutUint64(out[12:20], uint64(len(out)))
	return out
}

// walkHead reads the creation time and the length of an object from its first bytes.
func walkHead(b []byte) (at time.Time, total int64, ok bool) {
	if len(b) < walkHeader || string(b[:4]) != walkMagic {
		return time.Time{}, 0, false
	}
	return time.Unix(0, int64(binary.BigEndian.Uint64(b[4:12]))), int64(binary.BigEndian.Uint64(b[12:20])), true
}

// decodeWalk reads an object and accepts it only when it is the answer that a walk from start with these bounds gives:
// it replays the walk over the commits that the object holds, and the sequence, the reason that the walk stopped and
// the length of the object must all agree. An object that was cut, reordered or changed fails.
func decodeWalk(b []byte, start gitpack.SHA, limit int, maxBytes int64) (walkAnswer, bool) {
	_, total, ok := walkHead(b)
	if !ok || total != int64(len(b)) {
		return walkAnswer{}, false
	}
	a := walkAnswer{stop: b[walkHeader-1]}
	rest := b[walkHeader:]
	bl, k := binary.Uvarint(rest)
	if k <= 0 || bl > uint64(len(rest)-k) {
		return walkAnswer{}, false
	}
	a.boundary, rest = rest[k:k+int(bl)], rest[k+int(bl):]
	n, k := binary.Uvarint(rest)
	if k <= 0 || n == 0 || n > uint64(limit) {
		return walkAnswer{}, false
	}
	rest = rest[k:]
	listed := make([]RawCommit, 0, n)
	byID := make(map[gitpack.SHA][]byte, n)
	for i := uint64(0); i < n; i++ {
		l, k := binary.Uvarint(rest)
		if k <= 0 || l > uint64(len(rest)-k) {
			return walkAnswer{}, false
		}
		data := rest[k : k+int(l)]
		rest = rest[k+int(l):]
		id := gitpack.Hash(gitpack.Commit, data)
		if _, dup := byID[id]; dup {
			return walkAnswer{}, false
		}
		byID[id] = data
		listed = append(listed, RawCommit{SHA: id, Data: data})
	}
	if len(rest) != 0 {
		return walkAnswer{}, false
	}
	var out []RawCommit
	var held int64
	var cause byte = stopDone
	f := newFrontier(start)
walk:
	for f.more() {
		if len(out) >= limit {
			cause = stopLimit
			break
		}
		id, ok := f.next()
		if !ok {
			break
		}
		if len(out) > 0 && held >= maxBytes {
			cause = stopBytes
			if len(a.boundary) != 0 {
				return walkAnswer{}, false
			}
			break walk
		}
		d, have := byID[id]
		if !have {
			if len(out) == 0 || len(a.boundary) == 0 || gitpack.Hash(gitpack.Commit, a.boundary) != id || held+int64(len(a.boundary)) <= maxBytes {
				return walkAnswer{}, false
			}
			cause = stopBytes
			break walk
		}
		if len(out) > 0 && held+int64(len(d)) > maxBytes {
			return walkAnswer{}, false
		}
		info, err := parseCommitInfo(gitpack.Commit, d)
		if err != nil {
			return walkAnswer{}, false
		}
		out = append(out, RawCommit{SHA: id, Data: d})
		held += int64(len(d))
		f.expand(info.Parents)
	}
	if cause != stopBytes && len(a.boundary) != 0 || cause != a.stop || len(out) != len(listed) {
		return walkAnswer{}, false
	}
	for i := range out {
		if out[i].SHA != listed[i].SHA {
			return walkAnswer{}, false
		}
	}
	a.commits = out
	return a, true
}

func walkCharge(key string, a walkAnswer) int {
	data := int(walkBytes(a.commits)) + len(a.boundary)
	return data + data/8 + walkEntryCost*len(a.commits) + len(key) + 512
}

// exact copies b into a buffer whose capacity is its length; the allocator may still round the size up by an eighth,
// which walkCharge counts.
func exact(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	c := make([]byte, len(b))
	copy(c, b)
	return c
}

// keepWalkInMemory stores copies of the answer, each of exact size, so that the charge is what the entry retains and
// the commits do not hold the larger buffers that they were read into.
func (s *Service) keepWalkInMemory(key string, a walkAnswer, gen uint64) {
	c := walkCharge(key, a)
	if c > walkCacheEntryMax {
		return
	}
	own := walkAnswer{commits: make([]RawCommit, len(a.commits)), stop: a.stop, boundary: exact(a.boundary)}
	for i, rc := range a.commits {
		own.commits[i] = RawCommit{SHA: rc.SHA, Data: exact(rc.Data)}
	}
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if s.wgen == gen {
		s.wcache.put(walkCacheKey{key}, own, c)
	}
}

// recallWalk returns the kept answer for the inputs, from memory or from the bucket. grow reserves memory before the
// bytes of an object that is larger than the first read are read.
func (s *Service) recallWalk(ctx context.Context, gen uint64, key string, start gitpack.SHA, limit int, maxBytes int64, grow func(held, footprint int64) error) (walkAnswer, bool, error) {
	if v, ok := s.wcache.get(walkCacheKey{key}); ok {
		return v.(walkAnswer), true, nil
	}
	b, err := s.readWalk(ctx, key, 0, walkFirstRead)
	if err != nil {
		return walkAnswer{}, false, ctx.Err()
	}
	if b == nil {
		return walkAnswer{}, false, nil
	}
	_, total, ok := walkHead(b)
	if !ok || total > walkMaxObject || total < int64(len(b)) {
		s.dropWalk(ctx, key)
		return walkAnswer{}, false, nil
	}
	if total > int64(len(b)) {
		if grow != nil {
			if err := grow(0, total); err != nil {
				return walkAnswer{}, false, err
			}
		}
		rest, err := s.readWalk(ctx, key, int64(len(b)), total-int64(len(b)))
		if err != nil || rest == nil {
			return walkAnswer{}, false, ctx.Err()
		}
		b = append(b, rest...)
	}
	a, ok := decodeWalk(b, start, limit, maxBytes)
	if !ok {
		s.dropWalk(ctx, key)
		return walkAnswer{}, false, nil
	}
	s.keepWalkInMemory(key, a, gen)
	return a, true, nil
}

// readWalk reads a range of a kept walk while it holds the read budget. It returns nil bytes when the object is gone or
// cannot be read: the caller then walks.
func (s *Service) readWalk(ctx context.Context, key string, off, n int64) ([]byte, error) {
	release, err := s.admitRead(ctx, readBudgetFactor*n)
	if err != nil {
		return nil, err
	}
	defer release()
	ctx, cancel := context.WithTimeout(ctx, blockTimeout)
	defer cancel()
	b, err := s.st.GetRange(ctx, key, off, n)
	if err != nil || len(b) == 0 {
		return nil, nil
	}
	return b, nil
}

// rememberWalk keeps the answer in the background, for at most walkKeepers answers at once, so the request does not
// wait for the bucket. A failure to keep it costs a later request a walk and nothing else.
func (s *Service) rememberWalk(repo Repo, key string, a walkAnswer, gen uint64) {
	cost := 3 * (walkBytes(a.commits) + int64(len(a.boundary)))
	if cost > MemoryBudget || !s.keeping.TryAcquire(1) {
		return
	}
	if !s.budget.TryAcquire(cost) {
		s.keeping.Release(1)
		return
	}
	s.keepers.Add(1)
	go func() {
		defer s.keepers.Done()
		defer s.keeping.Release(1)
		defer s.budget.Release(cost)
		s.keepWalk(repo, key, a, gen)
	}()
}

func (s *Service) keepWalk(repo Repo, key string, a walkAnswer, gen uint64) {
	if s.createFenced(repo, key, encodeWalk(a, s.clk.Now()), "commit walk") {
		s.keepWalkInMemory(key, a, gen)
	}
}

// createFenced creates the kept object and reports whether it is kept: a failure to create it, and a repository that
// does not exist after the create, leave nothing behind.
func (s *Service) createFenced(repo Repo, key string, data []byte, what string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), blockTimeout)
	defer cancel()
	created, err := s.st.Create(ctx, key, data)
	if err != nil {
		s.logger.Warn("a "+what+" was not kept", "error", err.Error())
		return false
	}
	// BeginDelete changes no row for a key that is no retired file and fails with ErrRepoDeleted for a deleted
	// repository on every backend: the one read-only fence of the PackIndex seam.
	now := s.clk.Now()
	if _, err := s.index.BeginDelete(ctx, repo.String(), []string{key}, now, now, now); err != nil {
		if created {
			clean, cancel := context.WithTimeout(context.Background(), blockTimeout)
			defer cancel()
			if derr := s.deleteKey(clean, key); derr != nil {
				s.logger.Warn("a "+what+" of an unchecked repository was not removed", "error", derr.Error())
			}
		}
		if errors.Is(err, meta.ErrRepoDeleted) {
			s.Forget(repo, nil)
		}
		return false
	}
	return true
}

func (s *Service) dropWalk(ctx context.Context, name string) (removed, retry bool) {
	removed, err := s.removeKey(ctx, name)
	if err != nil {
		if ctx.Err() != nil {
			return false, true
		}
		s.logger.Warn("a kept commit walk was not removed", "error", err.Error())
	}
	return removed, false
}

// pruneWalks deletes the kept walks and tree indexes of the repository that are older than walkMemoAge, and the oldest
// ones beyond walkMemoMax. A failure is logged and the next pass tries again: the kept objects are an optimisation. A
// complete cycle reads the header of every kept object, so the next one waits for keptPruneWait.
func (s *Service) pruneWalks(ctx context.Context, repo Repo) {
	for _, dir := range []string{"walks", "trees"} {
		s.pruneKept(ctx, repo, dir, kindHeader[dir].len, kindHeader[dir].at, true)
	}
}

func treeHead(b []byte) (time.Time, bool) {
	at, _, _, err := treeindex.Head(b)
	return at, err == nil
}

type keptWalk struct {
	name string
	at   time.Time
}

type pruneResume struct {
	after   string
	keep    []keptWalk
	pending []string
	seen    int
	cutAt   string
}

func (s *Service) pruneKept(ctx context.Context, repo Repo, dir string, headLen int, headAt func([]byte) (time.Time, bool), wait bool) {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return
	}
	cursor := prefix + "/" + dir
	now := s.clk.Now()
	s.mu.Lock()
	resume, resuming := s.pruned[cursor]
	if s.pruning[cursor] || wait && !resuming && now.Before(s.pruneNext[cursor]) {
		s.mu.Unlock()
		return
	}
	if s.pruning == nil {
		s.pruning, s.pruneGen, s.pruneNext = map[string]bool{}, map[string]uint64{}, map[string]time.Time{}
	}
	s.pruning[cursor] = true
	delete(s.pruned, cursor)
	delete(s.pruneNext, cursor)
	gen := s.pruneGen[cursor]
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.pruning, cursor)
		delete(s.pruneGen, cursor)
		s.mu.Unlock()
	}()
	st := resume
	var read, dropped, failed int
	save := func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.pruneGen[cursor] != gen {
			return
		}
		if s.pruned == nil {
			s.pruned = map[string]pruneResume{}
		}
		if len(s.pruned) < walkPruneRepos {
			s.pruned[cursor] = st
		}
	}
	drop := func(name string) {
		removed, retry := s.dropWalk(ctx, name)
		if retry {
			st.pending = append(st.pending, name)
		}
		if removed {
			dropped++
			s.stats.walksPruned.Add(1)
		}
	}
	defer func() {
		if ctx.Err() != nil && read+dropped > 0 {
			s.logger.Debug("the prune of kept commit objects stopped before the end of the list and goes on at the next pass", "dir", dir, "read", read, "dropped", dropped, "failed", failed)
		}
	}()
	pending := st.pending
	st.pending = nil
	for _, name := range pending {
		drop(name)
	}
	progress := len(pending) > 0 && len(st.pending) < len(pending)
	for range walkPrunePages {
		names, err := s.st.List(ctx, cursor+"/", st.after, 1000)
		if err != nil {
			if ctx.Err() == nil {
				s.logger.Warn("the kept commit walks were not listed", "error", err.Error())
			}
			save()
			return
		}
		for _, n := range names {
			if ctx.Err() != nil {
				save()
				return
			}
			head, err := s.st.GetRange(ctx, n, 0, int64(headLen))
			if ctx.Err() != nil {
				if read == 0 && !progress {
					if st.cutAt == n {
						st.after, st.cutAt = n, ""
						failed++
					} else {
						st.cutAt = n
					}
				}
				save()
				return
			}
			read++
			st.seen++
			st.after, st.cutAt = n, ""
			if errors.Is(err, bucket.ErrNotFound) {
				continue
			}
			if err != nil {
				failed++
				continue
			}
			at, ok := headAt(head)
			if !ok || now.Sub(at) > walkMemoAge {
				drop(n)
				continue
			}
			i, _ := slices.BinarySearchFunc(st.keep, at, func(m keptWalk, at time.Time) int { return at.Compare(m.at) })
			st.keep = slices.Insert(st.keep, i, keptWalk{n, at})
			if len(st.keep) > walkMemoMax {
				drop(st.keep[len(st.keep)-1].name)
				st.keep = st.keep[:len(st.keep)-1]
			}
		}
		if len(names) < 1000 {
			s.stats.mu.Lock()
			s.mu.Lock()
			if s.pruneGen[cursor] == gen {
				if s.stats.keptCycle == nil {
					s.stats.keptCycle = map[string]int{}
				}
				s.stats.keptCycle[cursor] = st.seen
				if len(s.pruneNext) < walkPruneRepos {
					s.pruneNext[cursor] = s.clk.Now().Add(keptPruneWait)
				}
			}
			s.mu.Unlock()
			s.stats.mu.Unlock()
			if len(st.pending) > 0 {
				st = pruneResume{pending: st.pending}
				save()
			}
			return
		}
	}
	save()
}

func (s *Service) forgetWalks(prefix string) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	s.wgen++
	s.wcache.removeIf(func(k any) bool { w, ok := k.(walkCacheKey); return ok && strings.HasPrefix(w.key, prefix+"/") }, nil)
}
