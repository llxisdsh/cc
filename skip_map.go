package cc

import (
	"cmp"
	"sync/atomic"
	"unsafe"
)

const (
	skipMaxLevel     = 16
	skipDefaultLevel = 3
	skipBaseLinks    = 4
	skipExtraLinks   = skipMaxLevel - skipBaseLinks
)

const (
	// A node may be reachable at level zero before its upper links exist.
	// Loads can skip it. Store must retry until insertion publishes linked.
	skipFlagLinked uint32 = 1 << iota
	skipFlagMarked        // [bit1: marked]
	skipFlagLock          // [bit2: lock]
)

// SkipMap is a concurrent skip list. Reads traverse nodes without locking.
// Writers lock predecessor nodes while changing links.
// The zero value is ready to use. Share an initialized SkipMap by pointer.
type SkipMap[K cmp.Ordered, V any] struct {
	_        noCopy
	head     unsafe.Pointer // *skipNode[K, V]
	topLevel uintptr
	count    uintptr
}

type skipNode[K cmp.Ordered, V any] struct {
	// Group read-heavy fields in the first 64 bytes (cache line).
	// This dramatically reduces false sharing when the node is frequently accessed.
	key   K
	flags uint32 // [bit0: linked] [bit1: marked] [bit2: lock]
	level uint32
	value unsafe.Pointer                  // *V
	base  [skipBaseLinks]unsafe.Pointer   // *skipNode[K, V]
	extra *[skipExtraLinks]unsafe.Pointer // *skipNode[K, V]
}

// NewSkipMap initializes an empty concurrent skip map.
func NewSkipMap[K cmp.Ordered, V any]() *SkipMap[K, V] {
	m := new(SkipMap[K, V])
	m.ensureHead()
	return m
}

func (s *SkipMap[K, V]) ensureHead() *skipNode[K, V] {
	head := s.loadHead()
	if head != nil {
		return head
	}
	return s.slowInit()
}

//go:nosplit
func (s *SkipMap[K, V]) loadHead() *skipNode[K, V] {
	return (*skipNode[K, V])(loadPtr(&s.head))
}

//go:noinline
func (s *SkipMap[K, V]) slowInit() *skipNode[K, V] {
	for {
		head := s.loadHead()
		if head != nil {
			return head
		}

		head = newSkipMapHead[K, V]()
		atomic.CompareAndSwapUintptr(&s.topLevel, 0, skipDefaultLevel)
		if atomic.CompareAndSwapPointer(&s.head, nil, unsafe.Pointer(head)) {
			return head
		}
	}
}

func newSkipMapHead[K cmp.Ordered, V any]() *skipNode[K, V] {
	head := newSkipNode(*new(K), *new(V), skipMaxLevel)
	head.setFlag(skipFlagLinked)
	return head
}

// newSkipNode allocates a skip list node and extends the pointer array if it exceeds base links.
func newSkipNode[K cmp.Ordered, V any](k K, v V, level int) *skipNode[K, V] {
	n := &skipNode[K, V]{
		key:   k,
		level: uint32(level),
	}
	n.storeVal(v)
	if level > skipBaseLinks {
		n.extra = new([skipExtraLinks]unsafe.Pointer)
	}
	return n
}

//go:nosplit
func (n *skipNode[K, V]) baseAt(i int) *unsafe.Pointer {
	return (*unsafe.Pointer)(unsafe.Add(unsafe.Pointer(&n.base),
		uintptr(i)*unsafe.Sizeof(unsafe.Pointer(nil))))
}

//go:nosplit
func (n *skipNode[K, V]) extraAt(i int) *unsafe.Pointer {
	return (*unsafe.Pointer)(unsafe.Add(unsafe.Pointer(n.extra),
		uintptr(i)*unsafe.Sizeof(unsafe.Pointer(nil))))
}

//go:nosplit
func (n *skipNode[K, V]) storeVal(v V) {
	storePtr(&n.value, unsafe.Pointer(&v))
}

//go:nosplit
func (n *skipNode[K, V]) loadVal() V {
	return *(*V)(loadPtr(&n.value))
}

//go:nosplit
func (n *skipNode[K, V]) next(layer int) *skipNode[K, V] {
	if layer < skipBaseLinks {
		return (*skipNode[K, V])(loadPtr(n.baseAt(layer)))
	}
	return (*skipNode[K, V])(loadPtr(n.extraAt(layer - skipBaseLinks)))
}

//go:nosplit
func (n *skipNode[K, V]) setNext(layer int, dest *skipNode[K, V]) {
	if layer < skipBaseLinks {
		storePtr(n.baseAt(layer), unsafe.Pointer(dest))
		return
	}
	storePtr(n.extraAt(layer-skipBaseLinks), unsafe.Pointer(dest))
}

//go:nosplit
func (n *skipNode[K, V]) setFlag(f uint32) {
	atomic.OrUint32(&n.flags, f)
}

//go:nosplit
func (n *skipNode[K, V]) lock() {
	// inline BitLockUint32
	cur := atomic.LoadUint32(&n.flags)
	if atomic.CompareAndSwapUint32(&n.flags, cur&^skipFlagLock, cur|skipFlagLock) {
		return
	}
	slowBitLockUint32(&n.flags, skipFlagLock)
}

//go:nosplit
func (n *skipNode[K, V]) unlock() {
	// Must NOT use BitUnlockUint32Fast here!
	// In SkipMap, threads concurrently call setFlag(skipFlagLinked) using
	// atomic.OrUint32 while another thread might hold the lock bit.
	// If the lock holder uses the Fast version (non-atomic read + atomic store),
	// it can overwrite and permanently lose the concurrent skipFlagLinked update,
	// leading to "Lost Update" bugs (e.g., nodes silently skipped by Range).
	BitUnlockUint32(&n.flags, skipFlagLock)
}

//go:nosplit
func (n *skipNode[K, V]) hasFlag(f uint32) bool {
	return (loadUint32(&n.flags) & f) != 0
}

//go:nosplit
func (n *skipNode[K, V]) hasFlags(mask, expect uint32) bool {
	return (loadUint32(&n.flags) & mask) == expect
}

type skipNodeArray[K cmp.Ordered, V any] [skipMaxLevel]*skipNode[K, V]

//go:nosplit
func (a *skipNodeArray[K, V]) at(i int) **skipNode[K, V] {
	return (**skipNode[K, V])(unsafe.Add(unsafe.Pointer(a),
		uintptr(i)*unsafe.Sizeof((*skipNode[K, V])(nil))))
}

// randomLevel generates a level between 1 and maxLevel using simulated geometric distribution.
// Yields stable performance bypassing heavy standard rand routines.
func (s *SkipMap[K, V]) randomLevel() int {
	lvl := 1
	r := runtime_cheaprand()
	// Exhaust randomness effectively by taking 2 bits at a time (p=0.25).
	for (r & 3) == 0 {
		lvl++
		if lvl >= skipMaxLevel {
			lvl = skipMaxLevel
			break
		}
		r >>= 2
	}

	for {
		top := loadUintptr(&s.topLevel)
		if uintptr(lvl) <= top {
			break
		}
		if atomic.CompareAndSwapUintptr(&s.topLevel, top, uintptr(lvl)) {
			break
		}
	}
	return lvl
}

// Order NaNs before ordinary keys so they cannot hide a later key. Equality
// still follows Go map semantics: a NaN never matches a lookup.
func (s *SkipMap[K, V]) searchFrom(curr *skipNode[K, V], k K, prevs, nexts *skipNodeArray[K, V]) *skipNode[K, V] {
	top := int(loadUintptr(&s.topLevel)) - 1
	for i := top; i >= 0; i-- {
		nex := curr.next(i)
		for nex != nil && cmp.Less(nex.key, k) {
			curr = nex
			nex = curr.next(i)
		}
		*prevs.at(i) = curr
		*nexts.at(i) = nex
		// Early exit if found
		if nex != nil && nex.key == k {
			return nex
		}
	}
	return nil
}

func (s *SkipMap[K, V]) searchForDeleteFrom(curr *skipNode[K, V], k K, prevs, nexts *skipNodeArray[K, V]) int {
	foundAt := -1
	top := int(loadUintptr(&s.topLevel)) - 1
	for i := top; i >= 0; i-- {
		nex := curr.next(i)
		for nex != nil && cmp.Less(nex.key, k) {
			curr = nex
			nex = curr.next(i)
		}
		*prevs.at(i) = curr
		*nexts.at(i) = nex

		if foundAt == -1 && nex != nil && nex.key == k {
			foundAt = i
		}
	}
	return foundAt
}

func purgeLocks[K cmp.Ordered, V any](prevs *skipNodeArray[K, V], top int) {
	var locked *skipNode[K, V]
	for i := top; i >= 0; i-- {
		p := *prevs.at(i)
		if p != locked {
			p.unlock()
			locked = p
		}
	}
}

// Store sets the value for key.
//
// Notes:
//   - Concurrent stores to the same key use last-writer-wins semantics.
//     A separate load followed by a store is not an atomic update.
//   - Store and other writes preserve the original key on update. For example,
//     if +0 matches a stored -0, Range still yields -0. Reinserting after
//     deletion uses the new key.
func (s *SkipMap[K, V]) Store(key K, value V) {
	head := s.ensureHead()
	lvl := s.randomLevel()
	var prevs, nexts skipNodeArray[K, V]

	for {
		if hit := s.searchFrom(head, key, &prevs, &nexts); hit != nil {
			if hit.hasFlags(skipFlagLinked|skipFlagMarked, skipFlagLinked) {
				hit.storeVal(value)
				return
			}
			continue // Wait for insertion to publish or deletion to unlink the node.
		}

		lockedTop := -1
		isValid := true
		var p, nex, prevP *skipNode[K, V]

		for i := 0; isValid && i < lvl; i++ {
			p = *prevs.at(i)
			nex = *nexts.at(i)
			if p != prevP {
				p.lock()
				lockedTop = i
				prevP = p
			}
			isValid = !p.hasFlag(skipFlagMarked) &&
				(nex == nil || !nex.hasFlag(skipFlagMarked)) && p.next(i) == nex
		}

		if !isValid {
			purgeLocks(&prevs, lockedTop)
			continue
		}

		created := newSkipNode(key, value, lvl)
		for i := range lvl {
			created.setNext(i, *nexts.at(i))
			(*prevs.at(i)).setNext(i, created)
		}
		created.setFlag(skipFlagLinked)
		purgeLocks(&prevs, lockedTop)

		atomic.AddUintptr(&s.count, 1)
		return
	}
}

// Load returns the value for key and true if present.
// Otherwise, it returns the zero value of V and false.
func (s *SkipMap[K, V]) Load(key K) (value V, ok bool) {
	curr := s.loadHead()
	if curr == nil {
		return *new(V), false
	}
	top := int(loadUintptr(&s.topLevel)) - 1
	for i := top; i >= 0; i-- {
		nex := curr.next(i)
		for nex != nil && cmp.Less(nex.key, key) {
			curr = nex
			nex = curr.next(i)
		}

		if nex != nil && nex.key == key {
			if nex.hasFlags(skipFlagLinked|skipFlagMarked, skipFlagLinked) {
				return nex.loadVal(), true
			}
			return *new(V), false
		}
	}
	return *new(V), false
}

// loadNode returns the live node for key so FunnelMap.compute can preserve the
// stored key representation and update its value without a second search.
func (s *SkipMap[K, V]) loadNode(key K) *skipNode[K, V] {
	curr := s.loadHead()
	if curr == nil {
		return nil
	}
	top := int(loadUintptr(&s.topLevel)) - 1
	for i := top; i >= 0; i-- {
		nex := curr.next(i)
		for nex != nil && cmp.Less(nex.key, key) {
			curr = nex
			nex = curr.next(i)
		}

		if nex != nil && nex.key == key {
			if nex.hasFlags(skipFlagLinked|skipFlagMarked, skipFlagLinked) {
				return nex
			}
			return nil
		}
	}
	return nil
}

// Delete removes key from the map if present.
func (s *SkipMap[K, V]) Delete(key K) {
	s.LoadAndDelete(key)
}

// LoadAndDelete removes key and returns its previous value, if any.
// The loaded result reports whether key was present.
func (s *SkipMap[K, V]) LoadAndDelete(key K) (value V, loaded bool) {
	var prevs skipNodeArray[K, V]
	return s.loadAndDelete(key, nil, &prevs)
}

// During FunnelMap iteration a NaN must be removed by node identity. The
// caller serializes removals and visits targets in forward order, allowing
// each level to resume from its previous predecessor.
func (s *SkipMap[K, V]) loadAndDelete(key K, target *skipNode[K, V], prevs *skipNodeArray[K, V]) (value V, loaded bool) {
	head := s.loadHead()
	if head == nil {
		return *new(V), false
	}

	var (
		victim    *skipNode[K, V]
		marked    bool
		victimLvl = -1
		nexts     skipNodeArray[K, V]
	)
	for {
		var hitLvl int
		if target == nil {
			hitLvl = s.searchForDeleteFrom(head, key, prevs, &nexts)
		} else {
			hitLvl = int(target.level) - 1
			for i := range int(target.level) {
				p := *prevs.at(i)
				if p == nil || p.hasFlag(skipFlagMarked) {
					p = head // Another traversal can delete a saved predecessor.
				}
				for n := p.next(i); n != target; n = p.next(i) {
					if n == nil {
						return *new(V), false
					}
					p = n
				}
				*prevs.at(i), *nexts.at(i) = p, target
			}
		}

		isRemovable := hitLvl != -1 &&
			(*nexts.at(hitLvl)).hasFlags(skipFlagLinked|skipFlagMarked, skipFlagLinked) &&
			(int((*nexts.at(hitLvl)).level)-1) == hitLvl

		if marked || isRemovable {
			if !marked {
				victim = *nexts.at(hitLvl)
				victimLvl = hitLvl
				victim.lock()
				if victim.hasFlag(skipFlagMarked) {
					victim.unlock()
					return *new(V), false
				}
				victim.setFlag(skipFlagMarked)
				marked = true
			}

			lockedTop := -1
			isValid := true
			var p, nex, prevP *skipNode[K, V]

			for i := 0; isValid && i <= victimLvl; i++ {
				p = *prevs.at(i)
				nex = *nexts.at(i)
				if p != prevP {
					p.lock()
					lockedTop = i
					prevP = p
				}
				isValid = !p.hasFlag(skipFlagMarked) && p.next(i) == nex
			}

			if !isValid {
				purgeLocks(prevs, lockedTop)
				continue
			}

			for i := victimLvl; i >= 0; i-- {
				(*prevs.at(i)).setNext(i, victim.next(i))
			}
			victim.unlock()
			purgeLocks(prevs, lockedTop)

			atomic.AddUintptr(&s.count, ^uintptr(0))
			return victim.loadVal(), true
		}

		// The node is missing or we encountered a concurrent state change.
		// If hitLvl is -1, the node genuinely doesn't exist.
		// If the node exists but is marked, it's logically deleted by someone else.
		if hitLvl == -1 || (*nexts.at(hitLvl)).hasFlag(skipFlagMarked) {
			return *new(V), false
		}

		// Otherwise, the node is physically present but in a transient state
		// (e.g., being inserted or partially linked). We must retry.
	}
}

// computeNode applies one iteration callback while FunnelMap holds the root
// lock for this key. Recheck membership under that lock before calling yield.
func (s *SkipMap[K, V]) computeNode(node *skipNode[K, V], nanPrevs *skipNodeArray[K, V], it *MapEntry[K, V], yield func(*MapEntry[K, V]) bool) bool {
	if !node.hasFlags(skipFlagLinked|skipFlagMarked, skipFlagLinked) {
		return true
	}
	it.entry.key, it.entry.val, it.op = node.key, node.loadVal(), cancelOp
	more := yield(noEscape(it))
	switch it.op {
	case updateOp:
		node.storeVal(it.entry.val)
	case deleteOp:
		if node.key != node.key {
			s.loadAndDelete(node.key, node, nanPrevs)
		} else {
			s.Delete(node.key)
		}
	}
	return more
}

// LoadOrStore returns the existing value for key, if any. Otherwise, it
// stores and returns value. The loaded result reports whether key was present.
func (s *SkipMap[K, V]) LoadOrStore(key K, value V) (actual V, loaded bool) {
	return s.LoadOrStoreFn(key, func() V { return value })
}

// LoadOrStoreFn is like [SkipMap.LoadOrStore] but calls newValFn
// only if key is absent.
//
// Note: newValFn runs with predecessor nodes locked. Keep it short and
// return normally to release the locks.
func (s *SkipMap[K, V]) LoadOrStoreFn(key K, newValFn func() V) (actual V, loaded bool) {
	head := s.ensureHead()

	var (
		lvl          int
		prevs, nexts skipNodeArray[K, V]
	)
	for {
		top := int(loadUintptr(&s.topLevel))
		hit := s.searchFrom(head, key, &prevs, &nexts)
		if hit != nil {
			if hit.hasFlags(skipFlagLinked|skipFlagMarked, skipFlagLinked) {
				return hit.loadVal(), true
			}
			continue
		}

		lockedTop := -1
		isValid := true
		var p, nex, prevP *skipNode[K, V]

		if lvl == 0 {
			lvl = s.randomLevel()
			if lvl > top {
				continue
			}
		}

		for i := 0; isValid && i < lvl; i++ {
			p = *prevs.at(i)
			nex = *nexts.at(i)
			if p != prevP {
				p.lock()
				lockedTop = i
				prevP = p
			}
			isValid = !p.hasFlag(skipFlagMarked) &&
				(nex == nil || !nex.hasFlag(skipFlagMarked)) && p.next(i) == nex
		}

		if !isValid {
			purgeLocks(&prevs, lockedTop)
			continue
		}

		v := newValFn()
		created := newSkipNode(key, v, lvl)
		for i := range lvl {
			created.setNext(i, *nexts.at(i))
			(*prevs.at(i)).setNext(i, created)
		}
		created.setFlag(skipFlagLinked)
		purgeLocks(&prevs, lockedTop)

		atomic.AddUintptr(&s.count, 1)
		return v, false
	}
}

// Range calls yield for each key-value pair in ascending key order.
// It stops when yield returns false.
func (s *SkipMap[K, V]) Range(yield func(key K, value V) bool) {
	head := s.loadHead()
	if head == nil {
		return
	}

	curr := head.next(0)
	for curr != nil {
		if !curr.hasFlags(skipFlagLinked|skipFlagMarked, skipFlagLinked) {
			curr = curr.next(0)
			continue
		}
		if !yield(curr.key, curr.loadVal()) {
			break
		}
		curr = curr.next(0)
	}
}

// All returns an iterator over the key-value pairs visited by [SkipMap.Range].
//
//go:nosplit
func (s *SkipMap[K, V]) All() func(yield func(K, V) bool) {
	return s.Range
}

// Size returns the approximate number of entries in the map.
//
//go:nosplit
func (s *SkipMap[K, V]) Size() int {
	return int(loadUintptr(&s.count))
}

//go:linkname runtime_cheaprand runtime.cheaprand
//go:nosplit
func runtime_cheaprand() uint32
