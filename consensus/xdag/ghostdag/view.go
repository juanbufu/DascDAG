package ghostdag

import (
	"bytes"
	"container/heap"
	"slices"
)

// View is a read-only handle on a Core passed to a KFunc while the core lock is held.
// It must not be retained after the KFunc returns.
type View struct {
	c *Core
}

// WindowEntry is one block of a bounded past window.
type WindowEntry struct {
	Hash    [32]byte
	Height  uint64
	Parents [][32]byte
}

// Window returns the size highest blocks (by height, ties by lowest hash) of
// parents ∪ past(parents), ordered topologically by (height asc, hash asc).
//
// It runs a best-first search from parents with a max-heap on height. Since heights strictly
// decrease along parent edges, every block is discovered before any lower block is popped,
// so the result is exactly the top-size set and depends only on the past of parents —
// never on arrival order. Cost is O(size · log size + boundary).
func (v View) Window(parents [][32]byte, size int) []WindowEntry {
	if size <= 0 || len(parents) == 0 {
		return nil
	}

	h := &windowHeap{}
	seen := make(map[[32]byte]struct{}, size*2)

	push := func(x [32]byte) {
		if _, ok := seen[x]; ok {
			return
		}

		n, ok := v.c.nodes[x]
		if !ok {
			return
		}

		seen[x] = struct{}{}
		heap.Push(h, WindowEntry{Hash: x, Height: n.height, Parents: n.meta.Parents})
	}

	for _, p := range parents {
		push(p)
	}

	out := make([]WindowEntry, 0, size)
	for h.Len() > 0 && len(out) < size {
		e, _ := heap.Pop(h).(WindowEntry)
		out = append(out, e)

		for _, p := range e.Parents {
			push(p)
		}
	}

	slices.SortFunc(out, func(a, b WindowEntry) int {
		if a.Height != b.Height {
			if a.Height < b.Height {
				return -1
			}

			return 1
		}

		return bytes.Compare(a.Hash[:], b.Hash[:])
	})

	return out
}

type windowHeap []WindowEntry

func (w windowHeap) Len() int { return len(w) }

func (w windowHeap) Less(i, j int) bool {
	if w[i].Height != w[j].Height {
		return w[i].Height > w[j].Height
	}

	return bytes.Compare(w[i].Hash[:], w[j].Hash[:]) < 0
}

func (w windowHeap) Swap(i, j int) { w[i], w[j] = w[j], w[i] }

func (w *windowHeap) Push(x any) {
	e, _ := x.(WindowEntry)
	*w = append(*w, e)
}

func (w *windowHeap) Pop() any {
	old := *w
	e := old[len(old)-1]
	*w = old[:len(old)-1]

	return e
}
