package merged

import (
	"hash/fnv"
	"syscall"

	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

const upperTag = 1 << 63

// lowerID is the file ID of a node that the base tree shows. The top bit stays clear, so it never meets the ID
// of a node that was made in the upper.
func lowerID(path string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(path))
	return max(h.Sum64()&^upperTag, 1)
}

func upperID(unode uint64) uint64 { return unode | upperTag }

// promotion lists the lower nodes that a call gives a unode, ancestors first. The store makes them in the
// operation group of the call, so a call that fails leaves no promotion behind.
type promotion struct {
	steps []upperstore.Step
	nodes []*node
	idx   map[*node]int
}

// add puts n and its lower ancestors in the plan. The caller holds mu.
func (p *promotion) add(n *node) error {
	if n.unode.Load() != 0 {
		return nil
	}
	if _, ok := p.idx[n]; ok {
		return nil
	}
	if n.parent == nil {
		return syscall.ESTALE
	}
	if err := p.add(n.parent); err != nil {
		return err
	}
	nn := upperstore.NewNode{Kind: storeKind(n.kind), Mode: lowerMode(n.base), Origin: n.base.Path(), FromBase: true, FileID: lowerID(n.base.Path())}
	if n.kind == KindSymlink {
		t := n.target.Load()
		if t == nil {
			return syscall.EIO
		}
		nn.Origin, nn.Target = "", *t
	}
	p.idx[n] = len(p.steps)
	p.steps = append(p.steps, upperstore.Step{Parent: p.ref(n.parent), Name: n.name, New: nn, Pin: n.refs > 0})
	p.nodes = append(p.nodes, n)
	return nil
}

func (p *promotion) ref(n *node) uint64 {
	if u := n.unode.Load(); u != 0 {
		return u
	}
	return upperstore.Pending(p.idx[n])
}

// promoted runs do with a transaction that makes the lower nodes first, and records their unodes when it
// succeeds. do gets ref to name a node in the store calls. The caller holds mu.
func (f *FS) promoted(nodes []*node, do func(tx *upperstore.Tx, ref func(*node) uint64) error) error {
	p := &promotion{idx: map[*node]int{}}
	for _, n := range nodes {
		if err := p.add(n); err != nil {
			return err
		}
	}
	tx := f.st.Tx(p.steps)
	if err := do(tx, p.ref); err != nil {
		return errno(err)
	}
	if len(tx.Unodes) != len(p.nodes) {
		return nil
	}
	f.at(PointPromoted)
	for i, n := range p.nodes {
		if err := f.adopt(n, tx.Unodes[i], p.steps[i].Pin); err != nil {
			return err
		}
	}
	return nil
}

// adopt records the unode of a lower node and moves its registration. A node that the store pinned already
// needs no pin.
func (f *FS) adopt(n *node, u uint64, pinned bool) error {
	if n.refs > 0 {
		if f.byBase[n.base.Path()] == n {
			delete(f.byBase, n.base.Path())
		}
		if !pinned {
			if err := f.st.Pin(u); err != nil {
				return errno(err)
			}
		}
		n.pinned, f.byUnode[u] = true, n
	}
	n.unode.Store(u)
	return nil
}
