package server

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const (
	// homeTipsHeld bounds the names in all answers of one home that wait for their record.
	homeTipsHeld = 1 << 18
	// homeTipsTime bounds the record of what waited for one repository.
	homeTipsTime = 30 * time.Second
)

// homeSeen is what answers of a home said about the refs of one repository.
type homeSeen struct {
	id string
	// refs are the newest tips by name. absent are the names that an answer lacked, also when another answer had them.
	refs   map[string]api.Ref
	absent map[string]bool
	// whole is true when one of the answers listed every ref.
	whole bool
}

func (o *homeSeen) size() int { return 1 + len(o.refs) + len(o.absent) }

// add joins two sets of answers. Nobody knows which one is newer, so a name that only one of two lists has is absent too.
func (o *homeSeen) add(more homeSeen) {
	lacks := func(whole bool, list, other map[string]api.Ref) {
		for name := range other {
			if _, ok := list[name]; whole && !ok {
				o.absent[name] = true
			}
		}
	}
	lacks(o.whole, o.refs, more.refs)
	lacks(more.whole, more.refs, o.refs)
	for name, ref := range more.refs {
		if ref.Generation > o.refs[name].Generation {
			o.refs[name] = ref
		}
	}
	maps.Copy(o.absent, more.absent)
	o.whole = o.whole || more.whole
}

// sawRefs records in the background what the home answered. The request never waits for it, and never fails with it.
func (s *Server) sawRefs(hr *homeRead, whole bool, refs []api.Ref, absent ...string) {
	seen := homeSeen{id: hr.id, refs: make(map[string]api.Ref, len(refs)), absent: map[string]bool{}, whole: whole}
	for _, ref := range refs {
		seen.refs[ref.Name] = ref
	}
	for _, name := range absent {
		seen.absent[name] = true
	}
	h := hr.h
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ctx.Err() != nil {
		return
	}
	all := &seen
	if old := h.tips[hr.repo]; old != nil {
		h.tipsHeld -= old.size()
		delete(h.tips, hr.repo)
		if old.id == seen.id {
			old.add(seen)
			all = old
		}
	}
	if h.tipsHeld+all.size() > homeTipsHeld {
		h.count("record", store.ErrBusy)
		return
	}
	h.tips[hr.repo] = all
	h.tipsHeld += all.size()
	if !h.recording {
		h.recording = true
		h.work.Go(func() { s.recordTips(h) })
	}
}

// recordTips is the one recorder of h. It ends when nothing waits.
func (s *Server) recordTips(h *homePeer) {
	next := func() (repo store.Repo, seen *homeSeen) {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.ctx.Err() == nil {
			for repo, seen = range h.tips {
				delete(h.tips, repo)
				h.tipsHeld -= seen.size()
				return repo, seen
			}
		}
		h.recording = false
		return repo, nil
	}
	for repo, seen := next(); seen != nil; repo, seen = next() {
		err := s.recordSeen(h, repo.String(), seen)
		if errors.Is(err, meta.ErrHomeChanged) || errors.Is(err, meta.ErrNotFound) || errors.Is(err, meta.ErrRepoDeleted) {
			err = nil
		}
		if err != nil && h.ctx.Err() == nil {
			s.logger.WarnContext(h.ctx, "the last tips of a repository at its home are not recorded", "home", h.name, "repo", repo.String(), "error", logSafe(err))
		}
		h.count("record", err)
	}
}

// recordSeen writes only what is new. An answer that lacks a ref has no generation, so it can be older than the recorded
// tip. A ref is gone only when the home lacks it in an answer that it gave after this server saw that tip.
func (s *Server) recordSeen(h *homePeer, repo string, seen *homeSeen) error {
	ctx, cancel := context.WithTimeout(h.ctx, homeTipsTime)
	defer cancel()
	var names []string
	if !seen.whole && seen.size() <= homeAddPage {
		names = slices.AppendSeq(slices.Collect(maps.Keys(seen.refs)), maps.Keys(seen.absent))
	}
	stored, err := s.index.HomeTips(ctx, repo, names...)
	if err != nil {
		return err
	}
	lacked := func(name string) bool {
		_, here := seen.refs[name]
		return seen.absent[name] || seen.whole && !here
	}
	newer := maps.Clone(seen.refs)
	var tips, lost []meta.HomeTip
	for _, tip := range stored {
		if seen.refs[tip.Name].Generation > tip.Generation {
			continue
		}
		delete(newer, tip.Name)
		if tip.GoneAt.IsZero() && lacked(tip.Name) {
			lost = append(lost, tip)
		}
	}
	for _, ref := range newer {
		tip := meta.HomeTip{Name: ref.Name, Commit: ref.Commit, Generation: ref.Generation}
		tips = append(tips, tip)
		if lacked(ref.Name) {
			lost = append(lost, tip)
		}
	}
	for page := range slices.Chunk(tips, homeAddPage) {
		if err := s.index.AddHomeTips(ctx, repo, seen.id, page); err != nil {
			return err
		}
	}
	if len(lost) == 0 {
		return nil
	}
	now, err := h.list(ctx, repo)
	if err != nil {
		return err
	}
	held := make(map[string]bool, len(now))
	for _, ref := range now {
		held[ref.Name] = true
	}
	lost = slices.DeleteFunc(lost, func(tip meta.HomeTip) bool { return held[tip.Name] })
	for page := range slices.Chunk(lost, homeAddPage) {
		if err := s.index.EndHomeTips(ctx, repo, seen.id, page); err != nil {
			return err
		}
	}
	return nil
}

// list reads every ref of repo at the home.
func (h *homePeer) list(ctx context.Context, repo string) (refs []api.Ref, err error) {
	err = h.call(ctx, repo, "refs", nil, func(ctx context.Context, cl *client.Client) (err error) {
		refs, err = cl.Refs(ctx)
		return err
	})
	return refs, err
}
