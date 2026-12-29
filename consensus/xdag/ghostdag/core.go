package ghostdag

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"sync"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/types"
)

// KFunc returns the cluster parameter k used to color a block whose parent set is
// parents. It is evaluated both for real blocks (at insertion) and for the virtual block
// that merges all current tips. It must be a pure function of the past of parents so that
// every honest node derives the same coloring. The View is only valid during the call.
type KFunc func(v View, parents [][32]byte) uint64

// FixedK returns a KFunc that always yields k (classic GHOSTDAG).
func FixedK(k uint64) KFunc {
	return func(View, [][32]byte) uint64 { return k }
}

// coloring is the GHOSTDAG coloring of one block (or of the virtual block) relative to
// its own past: the selected parent, the merge set and which merge-set blocks are blue.
type coloring struct {
	selectedParent     [32]byte
	hasParent          bool
	mergeset           [][32]byte // past(B) \ (past(sp) ∪ {sp}), sorted by (BlueScore, hash)
	mergesetBlues      [][32]byte // blue blocks of the merge set, selected parent first
	blueSet            map[[32]byte]struct{}
	bluesAnticoneSizes map[[32]byte]uint64
	blueScore          uint64
	k                  uint64
}

type node struct {
	coloring

	meta     types.DAGBlockMeta
	height   uint64
	children [][32]byte
}

// orderCache memoizes the virtual coloring and the derived total order. It is rebuilt
// lazily after any mutation.
type orderCache struct {
	virtual  *coloring
	raw      [][32]byte        // pure GHOSTDAG order of all blocks
	pos      map[[32]byte]int  // index into raw
	colors   map[[32]byte]bool // current color of every block
	final    [][32]byte        // confirmed prefix (frozen) + unconfirmed remainder of raw
	chainTop [][32]byte        // selected chain from the selected tip down to genesis
	blue     int
}

// Core is the reusable greedy GHOSTDAG DAG store and coloring engine. It maintains
// parent/child edges, tips, per-block GHOSTDAG data (selected parent, blue score, merge-set
// coloring), the deterministic total order and the confirmed prefix.
//
// The per-block cluster parameter k is supplied by a KFunc, so the same core backs the
// fixed-k GHOSTDAG engine and the adaptive-k bounded-window DAGKNIGHT engine.
// Core is safe for concurrent use.
type Core struct {
	mu sync.Mutex

	kFn KFunc

	initialized bool
	genesis     [32]byte
	nodes       map[[32]byte]*node
	tips        map[[32]byte]struct{}

	confirmed      map[[32]byte]bool // hash -> frozen color
	confirmedOrder [][32]byte

	mergesetSum uint64

	cache *orderCache
}

// NewCore returns an empty core using kFn to choose k. A nil kFn means k = 0.
func NewCore(kFn KFunc) *Core {
	if kFn == nil {
		kFn = FixedK(0)
	}

	return &Core{
		kFn:       kFn,
		nodes:     make(map[[32]byte]*node),
		tips:      make(map[[32]byte]struct{}),
		confirmed: make(map[[32]byte]bool),
	}
}

// InitGenesis installs the genesis block. Genesis is blue, confirmed, and never returned by
// PopConfirmedAtDepth.
func (c *Core) InitGenesis(genesisHash [32]byte, tsNs uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.initialized {
		return types.ErrGenesisAlreadyInit
	}

	if genesisHash == ([32]byte{}) {
		return fmt.Errorf("%w: zero genesis hash", types.ErrInvalidBlock)
	}

	c.initialized = true
	c.genesis = genesisHash
	c.nodes[genesisHash] = &node{
		meta: types.DAGBlockMeta{Hash: genesisHash, TimestampNs: tsNs},
		coloring: coloring{
			blueSet:            map[[32]byte]struct{}{},
			bluesAnticoneSizes: map[[32]byte]uint64{},
		},
	}
	c.tips[genesisHash] = struct{}{}
	c.confirmed[genesisHash] = true
	c.confirmedOrder = append(c.confirmedOrder, genesisHash)
	c.cache = nil

	return nil
}

// AddBlock validates and inserts meta. If any parent is unknown it returns the sorted,
// de-duplicated list of missing parents and leaves the core untouched. Re-inserting a known
// hash is a no-op returning (nil, false, nil). inserted reports whether a new block was
// stored.
func (c *Core) AddBlock(meta *types.DAGBlockMeta) (missing [][32]byte, inserted bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.initialized {
		return nil, false, types.ErrNotInitialized
	}

	if err := validateMeta(meta); err != nil {
		return nil, false, err
	}

	if _, ok := c.nodes[meta.Hash]; ok {
		return nil, false, nil
	}

	for _, p := range meta.Parents {
		if _, ok := c.nodes[p]; !ok {
			missing = append(missing, p)
		}
	}

	if len(missing) > 0 {
		sortHashes(missing)

		return missing, false, nil
	}

	parents := slices.Clone(meta.Parents)
	k := c.kFn(View{c: c}, parents)
	cl := c.colorFor(parents, k)

	n := &node{coloring: *cl, meta: *meta.Clone()}
	n.meta.Parents = parents
	n.meta.BlueScore = cl.blueScore
	n.meta.SelectedParent = cl.selectedParent
	n.meta.InferredK = k
	// past(B) = past(sp) + sp + mergeset(B), where mergeset(B) = past(B) \ (past(sp) + sp).
	n.meta.PastSize = c.nodes[cl.selectedParent].meta.PastSize + 1 + uint64(len(cl.mergeset))
	n.meta.IsBlue = false
	n.meta.Confirmed = false

	for _, p := range parents {
		pn := c.nodes[p]
		pn.children = append(pn.children, meta.Hash)
		n.height = max(n.height, pn.height+1)

		delete(c.tips, p)
	}

	c.nodes[meta.Hash] = n
	c.tips[meta.Hash] = struct{}{}
	c.mergesetSum += uint64(len(cl.mergeset))
	c.cache = nil

	return nil, true, nil
}

func validateMeta(meta *types.DAGBlockMeta) error {
	if meta == nil {
		return fmt.Errorf("%w: nil meta", types.ErrInvalidBlock)
	}

	if meta.Hash == ([32]byte{}) {
		return fmt.Errorf("%w: zero hash", types.ErrInvalidBlock)
	}

	if len(meta.Parents) == 0 {
		return fmt.Errorf("%w: block %x has no parents", types.ErrInvalidBlock, meta.Hash[:4])
	}

	seen := make(map[[32]byte]struct{}, len(meta.Parents))
	for _, p := range meta.Parents {
		if p == meta.Hash {
			return fmt.Errorf("%w: block %x references itself", types.ErrInvalidBlock, meta.Hash[:4])
		}

		if _, dup := seen[p]; dup {
			return fmt.Errorf("%w: block %x has duplicate parent %x", types.ErrInvalidBlock, meta.Hash[:4], p[:4])
		}

		seen[p] = struct{}{}
	}

	return nil
}

// HasBlock reports whether h is stored.
func (c *Core) HasBlock(h [32]byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	_, ok := c.nodes[h]

	return ok
}

// Tips returns the current DAG tips sorted by hash.
func (c *Core) Tips() [][32]byte {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.sortedTips()
}

func (c *Core) sortedTips() [][32]byte {
	out := make([][32]byte, 0, len(c.tips))
	for h := range c.tips {
		out = append(out, h)
	}

	sortHashes(out)

	return out
}

// SelectedTip returns the tip with the highest blue score (lowest hash on ties), i.e. the
// selected parent of the virtual block.
func (c *Core) SelectedTip() ([32]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.initialized {
		return [32]byte{}, false
	}

	return c.ensureCache().virtual.selectedParent, true
}

// SelectedTipBlueScore returns the blue score of the selected tip (0 before genesis).
func (c *Core) SelectedTipBlueScore() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.initialized {
		return 0
	}

	return c.nodes[c.ensureCache().virtual.selectedParent].blueScore
}

// VirtualK returns the k used to color the virtual block merging all tips.
func (c *Core) VirtualK() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.initialized {
		return 0
	}

	return c.ensureCache().virtual.k
}

// OrderedBlocks returns the deterministic total order: the frozen confirmed prefix
// followed by the GHOSTDAG order of all unconfirmed blocks.
func (c *Core) OrderedBlocks() [][32]byte {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.initialized {
		return nil
	}

	return slices.Clone(c.ensureCache().final)
}

// BlockMeta returns a deep copy of the stored metadata with current color and
// confirmation status.
func (c *Core) BlockMeta(h [32]byte) (*types.DAGBlockMeta, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	n, ok := c.nodes[h]
	if !ok {
		return nil, false
	}

	return c.exportMeta(n), true
}

func (c *Core) exportMeta(n *node) *types.DAGBlockMeta {
	m := n.meta.Clone()
	cache := c.ensureCache()
	m.IsBlue = cache.colors[m.Hash]
	_, m.Confirmed = c.confirmed[m.Hash]

	return m
}

// Stats returns a snapshot of engine statistics.
func (c *Core) Stats() types.OrderingStats {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.initialized {
		return types.OrderingStats{}
	}

	cache := c.ensureCache()
	st := types.OrderingStats{
		TotalBlocks:      len(c.nodes),
		BlueBlocks:       cache.blue,
		RedBlocks:        len(c.nodes) - cache.blue,
		ConfirmedBlocks:  len(c.confirmedOrder),
		CurrentTips:      len(c.tips),
		CurrentInferredK: cache.virtual.k,
	}

	if len(c.nodes) > 1 {
		st.AvgAnticone = float64(c.mergesetSum) / float64(len(c.nodes)-1)
	}

	return st
}

// PopConfirmedAtDepth confirms every block in the past of (and including) the highest
// selected-chain block C with SelectedTip.BlueScore - C.BlueScore >= depth. Because the
// GHOSTDAG order lists past(C) ∪ {C} as a contiguous prefix, the confirmed set is always an
// ancestor-closed prefix of the total order. Newly confirmed blocks are returned once, in
// order; their position and color are frozen from then on.
func (c *Core) PopConfirmedAtDepth(depth uint64) []*types.DAGBlockMeta {
	return c.PopConfirmedAtDepthBefore(depth, 0)
}

// PopConfirmedAtDepthBefore is PopConfirmedAtDepth with the boundary chain block additionally
// proposed no later than maxTimestampNs (0: no time condition).
func (c *Core) PopConfirmedAtDepthBefore(depth, maxTimestampNs uint64) []*types.DAGBlockMeta {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.initialized {
		return nil
	}

	cache := c.ensureCache()
	tipScore := c.nodes[cache.virtual.selectedParent].blueScore

	var (
		boundary [32]byte
		found    bool
	)

	for _, h := range cache.chainTop {
		if tipScore-c.nodes[h].blueScore >= depth &&
			(maxTimestampNs == 0 || c.nodes[h].meta.TimestampNs <= maxTimestampNs) {
			boundary, found = h, true

			break
		}
	}

	if !found {
		return nil
	}

	var out []*types.DAGBlockMeta

	for _, h := range cache.raw[:cache.pos[boundary]+1] {
		if _, done := c.confirmed[h]; done {
			continue
		}

		c.confirmed[h] = cache.colors[h]
		c.confirmedOrder = append(c.confirmedOrder, h)
		out = append(out, c.exportMeta(c.nodes[h]))
	}

	if len(out) > 0 {
		c.cache = nil
	}

	return out
}

// ensureCache rebuilds the virtual coloring and the total order if needed. Lock held.
func (c *Core) ensureCache() *orderCache {
	if c.cache != nil {
		return c.cache
	}

	tips := c.sortedTips()
	virtual := c.colorFor(tips, c.kFn(View{c: c}, tips))

	// Selected chain from the selected tip down to genesis.
	var chainTop [][32]byte
	for h := virtual.selectedParent; ; {
		chainTop = append(chainTop, h)

		n := c.nodes[h]
		if !n.hasParent {
			break
		}

		h = n.selectedParent
	}

	raw := make([][32]byte, 0, len(c.nodes))
	colors := make(map[[32]byte]bool, len(c.nodes))

	for i := len(chainTop) - 1; i >= 0; i-- {
		n := c.nodes[chainTop[i]]
		for _, m := range n.mergeset {
			raw = append(raw, m)
			_, colors[m] = n.blueSet[m]
		}

		raw = append(raw, chainTop[i])
		colors[chainTop[i]] = true
	}

	for _, m := range virtual.mergeset {
		raw = append(raw, m)
		_, colors[m] = virtual.blueSet[m]
	}

	// Confirmed blocks keep the color they had when confirmed.
	for h, col := range c.confirmed {
		colors[h] = col
	}

	pos := make(map[[32]byte]int, len(raw))
	for i, h := range raw {
		pos[h] = i
	}

	final := slices.Clone(c.confirmedOrder)
	for _, h := range raw {
		if _, done := c.confirmed[h]; !done {
			final = append(final, h)
		}
	}

	blue := 0

	for _, col := range colors {
		if col {
			blue++
		}
	}

	c.cache = &orderCache{
		virtual:  virtual,
		raw:      raw,
		pos:      pos,
		colors:   colors,
		final:    final,
		chainTop: chainTop,
		blue:     blue,
	}

	return c.cache
}

// selectParent picks the parent with maximal blue score, breaking ties by lowest hash.
func (c *Core) selectParent(parents [][32]byte) [32]byte {
	best := parents[0]
	for _, p := range parents[1:] {
		if c.higherPriority(p, best) {
			best = p
		}
	}

	return best
}

func (c *Core) higherPriority(a, b [32]byte) bool {
	sa, sb := c.nodes[a].blueScore, c.nodes[b].blueScore
	if sa != sb {
		return sa > sb
	}

	return bytes.Compare(a[:], b[:]) < 0
}

// colorFor computes the greedy GHOSTDAG coloring of a (possibly virtual) block with the
// given parents and cluster parameter k. Lock held.
func (c *Core) colorFor(parents [][32]byte, k uint64) *coloring {
	sp := c.selectParent(parents)
	cl := &coloring{
		selectedParent:     sp,
		hasParent:          true,
		mergesetBlues:      [][32]byte{sp},
		blueSet:            map[[32]byte]struct{}{sp: {}},
		bluesAnticoneSizes: map[[32]byte]uint64{sp: 0},
		k:                  k,
	}
	cl.mergeset = c.mergesetOf(parents, sp)

	for _, cand := range cl.mergeset {
		ok, size, affected := c.checkBlue(cl, cand, k)
		if !ok {
			continue
		}

		cl.mergesetBlues = append(cl.mergesetBlues, cand)
		cl.blueSet[cand] = struct{}{}
		cl.bluesAnticoneSizes[cand] = size

		for b, s := range affected {
			cl.bluesAnticoneSizes[b] = s + 1
		}
	}

	cl.blueScore = c.nodes[sp].blueScore + uint64(len(cl.mergesetBlues))

	return cl
}

// mergesetOf returns past(B) \ (past(sp) ∪ {sp}) sorted by (BlueScore, hash), which is a
// topological order because a child's blue score strictly exceeds every parent's.
func (c *Core) mergesetOf(parents [][32]byte, sp [32]byte) [][32]byte {
	visited := map[[32]byte]struct{}{sp: {}}

	var (
		queue []([32]byte)
		out   [][32]byte
	)

	for _, p := range parents {
		if p != sp {
			queue = append(queue, p)
		}
	}

	for len(queue) > 0 {
		x := queue[0]
		queue = queue[1:]

		if _, ok := visited[x]; ok {
			continue
		}

		visited[x] = struct{}{}

		if c.isAncestor(x, sp) {
			continue
		}

		out = append(out, x)
		queue = append(queue, c.nodes[x].meta.Parents...)
	}

	slices.SortFunc(out, func(a, b [32]byte) int {
		sa, sb := c.nodes[a].blueScore, c.nodes[b].blueScore
		if sa != sb {
			if sa < sb {
				return -1
			}

			return 1
		}

		return bytes.Compare(a[:], b[:])
	})

	return out
}

// checkBlue tests whether cand can join the blue set of cl without violating the
// k-cluster property: |anticone(cand) ∩ blues| <= k and no blue's anticone exceeds k.
// It walks the selected chain until reaching a chain block in past(cand), as in Kaspa.
func (c *Core) checkBlue(cl *coloring, cand [32]byte, k uint64) (bool, uint64, map[[32]byte]uint64) {
	if uint64(len(cl.mergesetBlues)) > k {
		return false, 0, nil
	}

	affected := make(map[[32]byte]uint64)

	var size uint64

	level := cl
	for {
		for _, blue := range level.mergesetBlues {
			if c.isAncestor(blue, cand) {
				continue
			}

			bs := c.blueAnticoneSize(cl, blue)
			size++

			if size > k || bs >= k {
				return false, 0, nil
			}

			affected[blue] = bs
		}

		if !level.hasParent {
			break
		}

		next := level.selectedParent
		if c.isAncestor(next, cand) {
			break
		}

		level = &c.nodes[next].coloring
	}

	return true, size, affected
}

// blueAnticoneSize looks up blue's anticone size within the blue set of cl by walking the
// selected chain until the nearest coloring that recorded it.
func (c *Core) blueAnticoneSize(cl *coloring, blue [32]byte) uint64 {
	level := cl
	for {
		if s, ok := level.bluesAnticoneSizes[blue]; ok {
			return s
		}

		if !level.hasParent {
			return math.MaxUint64
		}

		level = &c.nodes[level.selectedParent].coloring
	}
}

// isAncestor reports whether a is in past(b) (strict). Heights strictly increase along
// edges, so the DFS prunes every block not higher than a.
func (c *Core) isAncestor(a, b [32]byte) bool {
	if a == b {
		return false
	}

	na, nb := c.nodes[a], c.nodes[b]
	if na == nil || nb == nil || na.height >= nb.height {
		return false
	}

	if a == c.genesis {
		return true
	}

	visited := make(map[[32]byte]struct{})
	stack := slices.Clone(nb.meta.Parents)

	for len(stack) > 0 {
		x := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if x == a {
			return true
		}

		if _, ok := visited[x]; ok {
			continue
		}

		visited[x] = struct{}{}

		nx := c.nodes[x]
		if nx.height <= na.height {
			continue
		}

		stack = append(stack, nx.meta.Parents...)
	}

	return false
}

func sortHashes(hs [][32]byte) {
	slices.SortFunc(hs, func(a, b [32]byte) int { return bytes.Compare(a[:], b[:]) })
}
