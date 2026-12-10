package ctl

import (
	"sync"

	"go.majorcontext.com/motte/internal/gitpack"
)

const presentNames = 262144

type presence struct {
	mu       sync.Mutex
	cur, old map[gitpack.SHA]struct{}
}

func (p *presence) has(sha gitpack.SHA) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.cur[sha]; ok {
		return true
	}
	if _, ok := p.old[sha]; !ok {
		return false
	}
	p.put(sha)
	return true
}

func (p *presence) add(shas ...gitpack.SHA) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, sha := range shas {
		p.put(sha)
	}
}

func (p *presence) put(sha gitpack.SHA) {
	if _, ok := p.cur[sha]; ok {
		return
	}
	if len(p.cur) >= presentNames/2 {
		p.old, p.cur = p.cur, nil
	}
	if p.cur == nil {
		p.cur = map[gitpack.SHA]struct{}{}
	}
	p.cur[sha] = struct{}{}
}
