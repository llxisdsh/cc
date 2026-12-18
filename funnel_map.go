package cc

import (
	"cmp"
	"math/rand/v2"
	"runtime"
	"sync/atomic"
	"unsafe"
)

const (
	// funnelEnableStoreInGrow lets writers continue inserting into the old table
	// while a resize leader is allocating/publishing the new table. Keep it off
	// when old-table writes or later migration work are expected to be expensive.
	funnelEnableStoreInGrow = false
)

// FunnelMap is a high-throughput, concurrent-safe hash map that leverages a
// SkipMap as its collision resolution mechanism. By combining the cache-friendly
// inline storage of a hash table with the lock-free ordered overflow management
// of a skip list, it retains the fast-path advantages of a traditional Map while
// exhibiting extreme resilience and sustained throughput even under pathological
// hash collision rates. It incorporates a PLocal counter to minimize global
// contention, pushing sequential throughput near hardware limits.
type FunnelMap[K cmp.Ordered, V any] struct {
	_        noCopy
	table    unsafe.Pointer // [*funnelTable]
	intKey   bool
	canDedup bool
	shrinkOn bool // [WithAutoShrink]
	seed     uintptr
	keyHash  HashFunc
	valEqual EqualFunc
	rs       unsafe.Pointer // [*funnelRebuildState]
	minLen   uintptr        // [WithCapacity]
}

// funnelRebuildState represents the current state of a resizing operation
type funnelRebuildState struct {
	hint      mapRebuildHint
	chunks    uint32  // number of chunks for resizing
	chunkSz   uintptr // size of each chunk for resizing
	latch     Latch
	oldTable  unsafe.Pointer // [*funnelTable]
	newTable  unsafe.Pointer // [*funnelTable]
	process   uint32         // atomic
	completed uint32         // atomic
}

// funnelTable represents the internal hash table structure.
type funnelTable[K cmp.Ordered, V any] struct {
	buckets   unsafeSlice[funnelBucket]
	mask      uintptr
	overflow  SkipMap[K, V]
	stripeCap int
	growCap   int
	size      PooledLocalCounterN // counter 0 tracks bucket-resident entries
}

// funnelBucket represents a hash table bucket with cache-line alignment.
type funnelBucket struct {
	// meta: metadata for fast entry lookups, must be 64-bit aligned
	_       [0]atomic.Uint64
	meta    uint64
	entries [fEntriesPerBucket]unsafe.Pointer // [*entryNoHash or *entryWithHash]
}

// NewFunnelMap creates a new FunnelMap instance. Direct initialization is also
// supported.
//
// Parameters:
//   - options: configuration options (WithCapacity, WithKeyHasher, etc.)
func NewFunnelMap[K cmp.Ordered, V any](
	options ...func(*MapConfig),
) *FunnelMap[K, V] {
	m := &FunnelMap[K, V]{}
	m.withOptions(options...)
	return m
}

func (m *FunnelMap[K, V]) withOptions(
	options ...func(*MapConfig),
) {
	var cfg MapConfig

	// parse options
	for _, o := range options {
		o(noEscape(&cfg))
	}
	m.init(noEscape(&cfg))
}

func (m *FunnelMap[K, V]) init(
	cfg *MapConfig,
) *funnelTable[K, V] {
	// parse interface
	if cfg.keyHash == nil {
		cfg.keyHash = parseKeyInterface[K]()
	}
	if cfg.valEqual == nil {
		cfg.valEqual = parseValueInterface[V]()
	}
	// perform initialization
	m.keyHash, m.valEqual, m.intKey = defaultHasher[K, V]()
	if cfg.keyHash != nil {
		m.keyHash = cfg.keyHash
		m.intKey = false
	}
	if cfg.valEqual != nil {
		m.valEqual = cfg.valEqual
	}
	m.canDedup = canDedupValue[V](m.valEqual, cfg.valEqual)

	m.seed = uintptr(rand.Uint64())
	newLen := fCalcTableLen(cfg.capacity)
	m.minLen = newLen
	m.shrinkOn = cfg.autoShrink
	newTable := newFunnelTable[K, V](newLen)
	atomic.StorePointer(&m.table, unsafe.Pointer(newTable))
	return newTable
}

func newFunnelTable[K cmp.Ordered, V any](tableLen uintptr) *funnelTable[K, V] {
	const capFactor = float64(fEntriesPerBucket) * loadFactor
	growCap := int(float64(tableLen) * capFactor)
	cpus := maxProcs()
	activeSizeSlots := cpus
	table := &funnelTable[K, V]{
		buckets:   makeUnsafeSlice[funnelBucket](tableLen),
		mask:      tableLen - 1,
		growCap:   growCap,
		stripeCap: (growCap + int(activeSizeSlots) - 1) / int(activeSizeSlots),
		size:      NewPooledLocalCounterN(1),
	}
	return table
}

// Load retrieves a value for the given key.
//
//go:nosplit
func (m *FunnelMap[K, V]) Load(key K) (value V, ok bool) {
	table := (*funnelTable[K, V])(loadPtr(&m.table))
	if table == nil {
		return *new(V), false
	}

	var hash uintptr
	var h1v uintptr
	var h2v uint8
	if m.intKey {
		hash = intHash[K](noescape(unsafe.Pointer(&key)))
		h1v = hash / fEntriesPerBucket
		h2v = h2(hash ^ (hash >> 16))
	} else {
		hash = m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h1v = h1(hash)
		h2v = h2(hash)
	}
	h2w := broadcast(h2v)
	idx := table.mask & h1v
	b := table.buckets.At(idx)
	meta := loadUint64(&b.meta)
	for marked := fMarkZeroBytes(meta ^ h2w); marked != 0; marked &= marked - 1 {
		j := firstMarkedByteIndex(marked)
		if ePtr := loadPtr(b.At(j)); ePtr != nil {
			if cacheHash[K]() {
				e := (*entryWithHash[K, V])(ePtr)
				if e.hash == hash && e.key == key {
					return e.val, true
				}
			} else {
				if (*entryNoHash[K, V])(ePtr).key == key {
					return (*entryNoHash[K, V])(ePtr).val, true
				}
			}
		}
	}
	if meta&opNextMask != 0 {
		return table.overflow.Load(key)
	}
	return *new(V), false
}

// Store inserts or updates a key-value pair.
func (m *FunnelMap[K, V]) Store(key K, value V) {
	table := (*funnelTable[K, V])(loadPtr(&m.table))
	if table == nil {
		table = m.slowInit()
	}

	var hash uintptr
	var h1v uintptr
	var h2v uint8
	if m.intKey {
		hash = intHash[K](noescape(unsafe.Pointer(&key)))
		h1v = hash / fEntriesPerBucket
		h2v = h2(hash ^ (hash >> 16))
	} else {
		hash = m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h1v = h1(hash)
		h2v = h2(hash)
	}
	h2w := broadcast(h2v)
	idx := table.mask & h1v
	root := table.buckets.At(idx)
	// Fast path: a safely comparable, unchanged value needs no write.
	if m.canDedup {
		meta := loadUint64(&root.meta)
		for marked := fMarkZeroBytes(meta ^ h2w); marked != 0; marked &= marked - 1 {
			j := firstMarkedByteIndex(marked)
			if ePtr := loadPtr(root.At(j)); ePtr != nil {
				if cacheHash[K]() {
					e := (*entryWithHash[K, V])(ePtr)
					if e.hash == hash && e.key == key {
						if m.valEqual(
							noescape(unsafe.Pointer(&e.val)),
							noescape(unsafe.Pointer(&value)),
						) {
							return
						}
						goto slowPath
					}
				} else {
					if (*entryNoHash[K, V])(ePtr).key == key {
						if m.valEqual(
							noescape(unsafe.Pointer(&(*entryNoHash[K, V])(ePtr).val)),
							noescape(unsafe.Pointer(&value)),
						) {
							return
						}
						goto slowPath
					}
				}
			}
		}
		if meta&opNextMask != 0 {
			if v, ok := table.overflow.Load(key); ok {
				if m.valEqual(
					noescape(unsafe.Pointer(&v)),
					noescape(unsafe.Pointer(&value)),
				) {
					return
				}
			}
		}
	}

slowPath:
	root.Lock()

	// This is the first check, checking if there is a rebuild operation in
	// progress after acquiring the Bucket lock
	if rs := (*funnelRebuildState)(loadPtr(&m.rs)); rs != nil {
		switch rs.hint {
		case mapGrowHint, mapShrinkHint:
			if fShouldHelpResize(rs) {
				root.Unlock()
				m.helpCopyAndWait(rs)
				table = (*funnelTable[K, V])(loadPtr(&m.table))
				idx = table.mask & h1v
				root = table.buckets.At(idx)
				goto slowPath
			}
		case mapRebuildBlockWritersHint:
			root.Unlock()
			rs.latch.Wait()
			table = (*funnelTable[K, V])(loadPtr(&m.table))
			idx = table.mask & h1v
			root = table.buckets.At(idx)
			goto slowPath
		default:
			// mapRebuildAllowWritersHint: allow concurrent writers
		}
	}

	// Verifies if table was replaced after lock acquisition.
	// Needed since another goroutine may have resized the table
	// between initial check and lock acquisition.
	if newTable := (*funnelTable[K, V])(loadPtr(&m.table)); table != newTable {
		root.Unlock()
		table = newTable
		idx = table.mask & h1v
		root = table.buckets.At(idx)
		goto slowPath
	}

	meta := loadUint64Fast(&root.meta)
	for marked := fMarkZeroBytes(meta ^ h2w); marked != 0; marked &= marked - 1 {
		j := firstMarkedByteIndex(marked)
		if ePtr := *root.At(j); ePtr != nil {
			if cacheHash[K]() {
				e := (*entryWithHash[K, V])(ePtr)
				if e.hash == hash && e.key == key {
					// Update
					newEntry := unsafe.Pointer(&entryWithHash[K, V]{hash: hash, key: e.key, val: value})
					storePtr(root.At(j), newEntry)
					root.Unlock()
					return
				}
			} else {
				e := (*entryNoHash[K, V])(ePtr)
				if e.key == key {
					// Update
					newEntry := unsafe.Pointer(&entryNoHash[K, V]{key: e.key, val: value})
					storePtr(root.At(j), newEntry)
					root.Unlock()
					return
				}
			}
		}
	}
	if empty := (^meta) & fMetaMask; empty != 0 {
		// A key can remain in overflow after an inline slot opens. Check
		// here to avoid a duplicate. A full root goes straight to the list.
		var inOverflow bool
		if meta&opNextMask != 0 {
			_, inOverflow = table.overflow.Load(key)
		}
		if !inOverflow {
			// publish pointer first, then meta; readers check meta before
			// pointer so they won't observe a partially-initialized entry,
			// and this reduces the window where meta is visible but pointer is
			// still nil
			emptyIdx := firstMarkedByteIndex(empty)
			var newEntry unsafe.Pointer
			if cacheHash[K]() {
				newEntry = unsafe.Pointer(&entryWithHash[K, V]{hash: hash, key: key, val: value})
			} else {
				newEntry = unsafe.Pointer(&entryNoHash[K, V]{key: key, val: value})
			}
			storePtr(root.At(emptyIdx), newEntry)
			newMeta := setByte(meta, h2v, emptyIdx)
			root.UnlockWithMeta(newMeta)
			table.size.Add(0, 1)
			return
		}
	}

	// overflow
	table.overflow.Store(key, value)
	root.UnlockWithMeta(meta | opNextMask)

	// Check if the table needs to grow
	if int(table.size.Get(0)) >= table.stripeCap {
		if loadPtr(&m.rs) == nil {
			totalSize := int(table.size.Value(0)) + table.overflow.Size()
			if totalSize >= table.growCap {
				m.tryResize(table, mapGrowHint, automaticResize)
			}
		}
	}
}

// Delete removes a key-value pair.
func (m *FunnelMap[K, V]) Delete(key K) {
	m.compute(&key, nil, nil, computeSkipIfNotFound|computeUsesValue)
}

// LoadOrStore retrieves an existing value or stores a new one if the key
// doesn't exist.
func (m *FunnelMap[K, V]) LoadOrStore(key K, value V) (actual V, loaded bool) {
	return m.compute(&key, &value, nil, computeInit|computeSkipIfFound|computeUsesValue)
}

// LoadOrStoreFn returns the existing value for the key if
// present. Otherwise, it tries to compute the value using the
// provided function and, if successful, stores and returns
// the computed value. The loaded result is true if the value was
// loaded, or false if computed.
//
// This call locks a hash table bucket while the compute function
// is executed. It means that modifications on other entries in
// the bucket will be blocked until the newValueFn executes. Consider
// this when the function includes long-running operations.
func (m *FunnelMap[K, V]) LoadOrStoreFn(
	key K,
	newValueFn func() V,
) (actual V, loaded bool) {
	fn := func(e *MapEntry[K, V]) {
		if e.Loaded() {
			return
		}
		e.Update(newValueFn())
	}
	return m.compute(&key, nil, fn, computeInit|computeSkipIfFound)
}

// LoadAndUpdate retrieves the value associated with the given key and updates
// it if the key exists.
//
// Parameters:
//   - key: The key to look up in the map.
//   - value: The new value to set if the key exists.
//
// Returns:
//   - previous: The loaded value associated with the key (if it existed),
//     otherwise a zero-value of V.
//   - loaded: True if the key existed and the value was updated,
//     false otherwise.
func (m *FunnelMap[K, V]) LoadAndUpdate(key K, value V) (previous V, loaded bool) {
	return m.compute(&key, &value, nil, computeSkipIfNotFound|computeUsesValue)
}

// LoadAndDelete retrieves the value for a key and deletes it from the map.
func (m *FunnelMap[K, V]) LoadAndDelete(key K) (previous V, loaded bool) {
	return m.compute(&key, nil, nil, computeSkipIfNotFound|computeUsesValue)
}

// Swap stores a key-value pair and returns the previous value if any.
func (m *FunnelMap[K, V]) Swap(key K, value V) (previous V, loaded bool) {
	return m.compute(&key, &value, nil, computeInit|computeUsesValue)
}

// CompareAndSwap atomically replaces an existing value with a new value.
// If the existing value matches the expected value.
func (m *FunnelMap[K, V]) CompareAndSwap(key K, old V, new V) (swapped bool) {
	table := (*funnelTable[K, V])(loadPtr(&m.table))
	if table == nil {
		return false
	}
	if !m.canDedup {
		if m.valEqual == nil {
			panicFunnelMapCompareAndSwapValueNotComparable()
		}
		// Validate old before acquiring a root bucket lock so an uncomparable
		// dynamic interface value panics without leaving the bucket locked.
		_ = m.valEqual(noescape(unsafe.Pointer(&old)), noescape(unsafe.Pointer(&old)))
	}
	fn := func(e *MapEntry[K, V]) {
		if e.Loaded() {
			if m.valEqual(
				noescape(unsafe.Pointer(&e.entry.val)),
				noescape(unsafe.Pointer(&old)),
			) {
				e.Update(new)
				swapped = true
			}
		}
	}
	m.compute(&key, nil, fn, computeSkipIfNotFound)
	return swapped
}

// CompareAndDelete atomically deletes an existing entry.
// If its value matches the expected value.
func (m *FunnelMap[K, V]) CompareAndDelete(key K, old V) (deleted bool) {
	table := (*funnelTable[K, V])(loadPtr(&m.table))
	if table == nil {
		return false
	}
	if !m.canDedup {
		if m.valEqual == nil {
			panicFunnelMapCompareAndDeleteValueNotComparable()
		}
		// Validate old before acquiring a root bucket lock so an uncomparable
		// dynamic interface value panics without leaving the bucket locked.
		_ = m.valEqual(noescape(unsafe.Pointer(&old)), noescape(unsafe.Pointer(&old)))
	}
	fn := func(e *MapEntry[K, V]) {
		if e.Loaded() {
			if m.valEqual(
				noescape(unsafe.Pointer(&e.entry.val)),
				noescape(unsafe.Pointer(&old)),
			) {
				e.Delete()
				deleted = true
			}
		}
	}
	m.compute(&key, nil, fn, computeSkipIfNotFound)
	return deleted
}

// Compute performs a compute-style, atomic update for the given key.
//
// Concurrency model:
//   - Acquires the root-bucket lock to serialize write/resize cooperation.
//   - If a resize is observed, cooperates to finish copying and restarts on
//     the latest table.
//
// Callback signature:
//
//		fn(e *MapEntry[K, V])
//
//	  - Use e.Loaded() and e.Value() to inspect the current state
//	  - Use e.Update(newV) to upsert; Use e.Delete() to remove
//
// Parameters:
//
//   - key: The key to process
//   - fn: Callback function (called regardless of value existence)
//
// Returns:
//   - actual: The value as returned by the callback.
//   - loaded: True if the key existed before the callback, false otherwise.
//
// fn must return normally to release the root lock. Recover inside fn
// if needed.
func (m *FunnelMap[K, V]) Compute(
	key K,
	fn func(e *MapEntry[K, V]),
) (actual V, loaded bool) {
	return m.compute(&key, nil, fn, computeInit)
}

func (m *FunnelMap[K, V]) compute(
	key *K,
	val *V,
	fn func(*MapEntry[K, V]),
	flags computeFlags,
) (actual V, loaded bool) {
	table := (*funnelTable[K, V])(loadPtr(&m.table))
	if table == nil {
		if flags&computeInit == 0 {
			return *new(V), false
		}
		table = m.slowInit()
	}

	var hash uintptr
	var h1v uintptr
	var h2v uint8
	if m.intKey {
		hash = intHash[K](noescape(unsafe.Pointer(key)))
		h1v = hash / fEntriesPerBucket
		h2v = h2(hash ^ (hash >> 16))
	} else {
		hash = m.keyHash(noescape(unsafe.Pointer(key)), m.seed)
		h1v = h1(hash)
		h2v = h2(hash)
	}
	h2w := broadcast(h2v)
	idx := table.mask & h1v
	root := table.buckets.At(idx)
	// Fast path: lock-free read
	canReturnEqual := flags&computeUsesValue != 0 && val != nil && m.canDedup
	if flags&(computeSkipIfFound|computeSkipIfNotFound) != 0 || canReturnEqual {
		meta := loadUint64(&root.meta)
		for marked := fMarkZeroBytes(meta ^ h2w); marked != 0; marked &= marked - 1 {
			j := firstMarkedByteIndex(marked)
			if ePtr := loadPtr(root.At(j)); ePtr != nil {
				if cacheHash[K]() {
					e := (*entryWithHash[K, V])(ePtr)
					if e.hash == hash && e.key == *key {
						if flags&computeSkipIfFound != 0 {
							return e.val, true
						}
						if canReturnEqual && m.valEqual(
							noescape(unsafe.Pointer(&e.val)),
							noescape(unsafe.Pointer(val)),
						) {
							return e.val, true
						}
						goto slowPath
					}
				} else {
					e := (*entryNoHash[K, V])(ePtr)
					if e.key == *key {
						if flags&computeSkipIfFound != 0 {
							return e.val, true
						}
						if canReturnEqual && m.valEqual(
							noescape(unsafe.Pointer(&e.val)),
							noescape(unsafe.Pointer(val)),
						) {
							return e.val, true
						}
						goto slowPath
					}
				}
			}
		}
		if meta&opNextMask != 0 {
			if v, ok := table.overflow.Load(*key); ok {
				if flags&computeSkipIfFound != 0 {
					return v, true
				}
				if canReturnEqual && m.valEqual(
					noescape(unsafe.Pointer(&v)),
					noescape(unsafe.Pointer(val)),
				) {
					return v, true
				}
				goto slowPath
			}
		}
		// Key not found in fast path
		if flags&computeSkipIfNotFound != 0 {
			return *new(V), false
		}
	}

slowPath:
	root.Lock()

	// This is the first check, checking if there is a rebuild operation in
	// progress after acquiring the Bucket lock
	if flags&computeIgnoreHint == 0 {
		if rs := (*funnelRebuildState)(loadPtr(&m.rs)); rs != nil {
			switch rs.hint {
			case mapGrowHint, mapShrinkHint:
				if fShouldHelpResize(rs) {
					root.Unlock()
					m.helpCopyAndWait(rs)
					table = (*funnelTable[K, V])(loadPtr(&m.table))
					idx = table.mask & h1v
					root = table.buckets.At(idx)
					goto slowPath
				}
			case mapRebuildBlockWritersHint:
				root.Unlock()
				rs.latch.Wait()
				table = (*funnelTable[K, V])(loadPtr(&m.table))
				idx = table.mask & h1v
				root = table.buckets.At(idx)
				goto slowPath
			default:
				// mapRebuildAllowWritersHint: allow concurrent writers
			}
		}
	}

	// Verifies if table was replaced after lock acquisition.
	// Needed since another goroutine may have resized the table
	// between initial check and lock acquisition.
	if newTable := (*funnelTable[K, V])(loadPtr(&m.table)); table != newTable {
		root.Unlock()
		table = newTable
		idx = table.mask & h1v
		root = table.buckets.At(idx)
		goto slowPath
	}

	var j uintptr
	it := MapEntry[K, V]{entry: entryNoHash[K, V]{key: *key}}
	meta := loadUint64Fast(&root.meta)
	for marked := fMarkZeroBytes(meta ^ h2w); marked != 0; marked &= marked - 1 {
		j = firstMarkedByteIndex(marked)
		if ePtr := *root.At(j); ePtr != nil {
			if cacheHash[K]() {
				e := (*entryWithHash[K, V])(ePtr)
				if e.hash == hash && e.key == *key {
					it.entry.key, it.entry.val, it.loaded = e.key, e.val, true
					break
				}
			} else {
				e := (*entryNoHash[K, V])(ePtr)
				if e.key == *key {
					it.entry.key, it.entry.val, it.loaded = e.key, e.val, true
					break
				}
			}
		}
	}
	var overflowNode *skipNode[K, V]
	if !it.loaded {
		if meta&opNextMask != 0 {
			if node := table.overflow.loadNode(*key); node != nil {
				it.entry.key, it.entry.val, it.loaded = node.key, node.loadVal(), true
				overflowNode = node
			}
		}
	}

	// --- Compute Logic ---
	retV := it.entry.val
	if flags == computeInit|computeSkipIfFound|computeUsesValue { //nolint:staticcheck
		// LoadOrStore
		if !it.loaded {
			it.entry.val = *val
			it.op = updateOp
			retV = it.entry.val
		}
	} else if flags == computeSkipIfNotFound|computeUsesValue {
		if it.loaded {
			if val != nil {
				// LoadAndUpdate
				it.entry.val = *val
				it.op = updateOp
			} else {
				// LoadAndDelete, Delete
				it.op = deleteOp
			}
		}
	} else if flags == computeInit|computeUsesValue {
		// Swap, Store
		it.entry.val = *val
		it.op = updateOp
	} else {
		// Compute, LoadOrStoreFn, CompareAnd...
		fn(noEscape(&it))
		retV = it.entry.val
	}

	switch it.op {
	case updateOp:
		if it.loaded {
			if overflowNode != nil {
				overflowNode.storeVal(it.entry.val)
				root.Unlock()
				return retV, it.loaded
			}
			// Update
			var newEntry unsafe.Pointer
			if cacheHash[K]() {
				newEntry = unsafe.Pointer(&entryWithHash[K, V]{hash: hash, key: it.entry.key, val: it.entry.val})
			} else {
				newEntry = unsafe.Pointer(&entryNoHash[K, V]{key: it.entry.key, val: it.entry.val})
			}
			storePtr(root.At(j), newEntry)
			root.Unlock()
			return retV, it.loaded
		}

		// Insert into empty slot
		if empty := (^meta) & fMetaMask; empty != 0 {
			emptyIdx := firstMarkedByteIndex(empty)
			// publish pointer first, then meta; readers check meta before
			// pointer so they won't observe a partially-initialized entry,
			// and this reduces the window where meta is visible but pointer is
			// still nil
			var newEntry unsafe.Pointer
			if cacheHash[K]() {
				newEntry = unsafe.Pointer(&entryWithHash[K, V]{hash: hash, key: *key, val: it.entry.val})
			} else {
				newEntry = unsafe.Pointer(&entryNoHash[K, V]{key: *key, val: it.entry.val})
			}
			storePtr(root.At(emptyIdx), newEntry)
			newMeta := setByte(meta, h2v, emptyIdx)
			root.UnlockWithMeta(newMeta)
			table.size.Add(0, 1)
			return retV, it.loaded
		}
		table.overflow.Store(*key, it.entry.val)
		root.UnlockWithMeta(meta | opNextMask)

		// Check if the table needs to grow
		if int(table.size.Get(0)) >= table.stripeCap {
			if loadPtr(&m.rs) == nil {
				totalSize := int(table.size.Value(0)) + table.overflow.Size()
				if totalSize >= table.growCap {
					m.tryResize(table, mapGrowHint, automaticResize)
				}
			}
		}
		return retV, it.loaded
	case deleteOp:
		if !it.loaded {
			root.Unlock()
			return retV, it.loaded
		}
		if overflowNode != nil {
			table.overflow.Delete(*key)
			root.Unlock()
			// Overflow deletes do not empty an inline bucket. Sample the
			// skip list count, including the last overflow entry.
			if m.shrinkOn && table.mask >= m.minLen && table.overflow.Size()&shrinkCheckMask == 0 {
				m.shrinkIfNeeded(table, automaticResize)
			}
			return retV, it.loaded
		}
		// Delete
		storePtr(root.At(j), nil)
		newMeta := setByte(meta, h2Empty, j)
		root.UnlockWithMeta(newMeta)
		table.size.Add(0, ^uintptr(0))

		if m.shrinkOn && newMeta&metaDataMask == metaEmpty && table.mask >= m.minLen {
			m.shrinkIfNeeded(table, automaticResize)
		}
		return retV, it.loaded
	default:
		// cancelOp: no-op
		root.Unlock()
		return retV, it.loaded
	}
}

// Range iterates all entries.
// Notes:
//   - The iteration directly traverses bucket data. The data is not guaranteed
//     to be real-time but provides eventual consistency.
//     In extreme cases, the same value may be traversed twice
//     (if it gets deleted and re-added later during iteration).
func (m *FunnelMap[K, V]) Range(yield func(key K, value V) bool) {
	table := (*funnelTable[K, V])(loadPtr(&m.table))
	if table == nil {
		return
	}
	for i := uintptr(0); i <= table.mask; i++ {
		b := table.buckets.At(i)
		meta := loadUint64(&b.meta)
		for marked := meta & fMetaMask; marked != 0; marked &= marked - 1 {
			j := firstMarkedByteIndex(marked)
			if ePtr := loadPtr(b.At(j)); ePtr != nil {
				if cacheHash[K]() {
					e := (*entryWithHash[K, V])(ePtr)
					if !yield(e.key, e.val) {
						return
					}
				} else {
					e := (*entryNoHash[K, V])(ePtr)
					if !yield(e.key, e.val) {
						return
					}
				}
			}
		}
	}
	table.overflow.Range(yield)
}

// All returns an iterator function for use with range-over-func.
// It provides the same functionality as Range but in iterator form.
//
//go:nosplit
func (m *FunnelMap[K, V]) All() func(yield func(K, V) bool) {
	return m.Range
}

// Size sums the inline counter stripes and the overflow list's count.
// Concurrent updates may occur between those reads.
//
//go:nosplit
func (m *FunnelMap[K, V]) Size() int {
	table := (*funnelTable[K, V])(loadPtr(&m.table))
	if table == nil {
		return 0
	}
	totalSize := int(table.size.Value(0)) + table.overflow.Size()
	return max(totalSize, 0)
}

// ToMap collects up to limit entries into a map[K]V.
// Omitting limit collects everything; limit <= 0 returns an empty map.
func (m *FunnelMap[K, V]) ToMap(limit ...int) map[K]V {
	l := maxInt
	if len(limit) != 0 {
		l = limit[0]
		if l <= 0 {
			return map[K]V{}
		}
	}

	a := make(map[K]V, min(m.Size(), l))
	for k, v := range m.All() {
		a[k] = v
		l--
		if l == 0 {
			break
		}
	}
	return a
}

// Entries returns an iterator function for use with range-over-func.
// It provides the same functionality as ComputeRange but in iterator form.
//
//go:nosplit
func (m *FunnelMap[K, V]) Entries() func(yield func(e *MapEntry[K, V]) bool) {
	return m.ComputeRange
}

// ComputeRange iterates all entries and applies a user callback.
//
// Callback signature:
//
//		yield(e *MapEntry[K, V]) bool
//
//	  - e.Update(newV): update the entry to newV
//	  - e.Delete(): delete the entry
//	  - default (no op): keep the entry unchanged
//	  - return true to continue; return false to stop iteration
//
// Concurrency & consistency:
//   - Allows concurrent writers during iteration.
//   - Holds the root lock while calling yield and applying its change to
//     an inline entry or an overflow node. yield must return normally.
//   - After a resize, continues from the first unvisited root or overflow
//     node. A table change does not replay earlier callbacks.
//   - Provides weakly consistent iteration: entries may be updated, added,
//     or removed concurrently, and may or may not be observed. A NaN key or
//     a key containing NaN moved by a concurrent resize may be skipped.
//   - With [WithAutoShrink], deletions on the current table may trigger one
//     shrink after the scan.
//
// Parameters:
//   - yield: user function applied to each key-value pair.
//
// Recommendation: keep yield lightweight to reduce lock hold time.
func (m *FunnelMap[K, V]) ComputeRange(yield func(e *MapEntry[K, V]) bool) {
	table := (*funnelTable[K, V])(loadPtr(&m.table))
	if table == nil {
		return
	}
	it := MapEntry[K, V]{
		loaded: true,
	}
	// Local atomic uint32 avoids carrying a loop flag in a register across yield:
	// 0 = disabled, 1 = armed (auto-shrink on), 2 = deleted.
	var shrinkState uint32
	if m.shrinkOn {
		shrinkState = 1
	}

	for i := uintptr(0); i <= table.mask; i++ {
		b := table.buckets.At(i)
		if loadUint64(&b.meta) == metaEmpty && loadPtr(&m.rs) == nil && loadPtr(&m.table) == unsafe.Pointer(table) {
			continue
		}
		b.Lock()
		if loadPtr(&m.rs) != nil || loadPtr(&m.table) != unsafe.Pointer(table) {
			if !m.validateRangeRoot(table, b) {
				m.computeRangeRemaining(table, i, nil, yield)
				return
			}
		}

		meta := loadUint64Fast(&b.meta)
		for marked := meta & fMetaMask; marked != 0; marked &= marked - 1 {
			j := firstMarkedByteIndex(marked)
			ePtr := *b.At(j)

			var entryHash uintptr
			if cacheHash[K]() {
				e := (*entryWithHash[K, V])(ePtr)
				entryHash, it.entry.key, it.entry.val = e.hash, e.key, e.val
			} else {
				e := (*entryNoHash[K, V])(ePtr)
				it.entry.key, it.entry.val = e.key, e.val
			}

			it.op = cancelOp
			shouldContinue := yield(noEscape(&it))

			switch it.op {
			case updateOp:
				var newEntry unsafe.Pointer
				if cacheHash[K]() {
					newEntry = unsafe.Pointer(&entryWithHash[K, V]{hash: entryHash, key: it.entry.key, val: it.entry.val})
				} else {
					newEntry = unsafe.Pointer(&entryNoHash[K, V]{key: it.entry.key, val: it.entry.val})
				}
				storePtr(b.At(j), newEntry)
			case deleteOp:
				if atomic.LoadUint32(&shrinkState) == 1 {
					atomic.StoreUint32(&shrinkState, 2)
				}
				storePtr(b.At(j), nil)
				meta = setByte(meta, h2Empty, j)
				storeUint64(&b.meta, meta)
				table.size.Add(0, ^uintptr(0))
			default:
				// cancelOp: no-op
			}

			if !shouldContinue {
				b.Unlock()
				goto done
			}
		}
		b.Unlock()
	}

	// Walk the live skip list. A copy would share its nodes but update
	// a separate count when a callback deletes one.
	if head := table.overflow.loadHead(); head != nil {
		var nanPrevs skipNodeArray[K, V]
		for node := head.next(0); node != nil; node = node.next(0) {
			k := node.key
			var h1v uintptr
			if m.intKey {
				h1v = intHash[K](noescape(unsafe.Pointer(&k))) / fEntriesPerBucket
			} else if k == k {
				h1v = h1(m.keyHash(noescape(unsafe.Pointer(&k)), m.seed))
			}
			// NaNs have no matching key writer. Root zero serializes traversals
			// that modify these nodes and participates in the resize barrier.
			b := table.buckets.At(h1v & table.mask)
			b.Lock()
			if loadPtr(&m.rs) != nil || loadPtr(&m.table) != unsafe.Pointer(table) {
				if !m.validateRangeRoot(table, b) {
					m.computeRangeRemaining(table, table.mask+1, node, yield)
					return
				}
			}
			it.op = cancelOp
			shouldContinue := table.overflow.computeNode(node, &nanPrevs, &it, yield)
			b.Unlock()
			if it.op == deleteOp && atomic.LoadUint32(&shrinkState) == 1 {
				atomic.StoreUint32(&shrinkState, 2)
			}
			if !shouldContinue {
				break
			}
		}
	}

done:
	if atomic.LoadUint32(&shrinkState) == 2 {
		m.shrinkIfNeeded(table, automaticShrinkFit)
	}
}

// Called with b locked. Returns with the lock held only if table is still
// current. A rebuild that kept the table only retries the lock.
//
//go:noinline
func (m *FunnelMap[K, V]) validateRangeRoot(table *funnelTable[K, V], b *funnelBucket) bool {
	for {
		rs := (*funnelRebuildState)(loadPtr(&m.rs))
		if rs == nil {
			break
		}
		if (rs.hint == mapGrowHint || rs.hint == mapShrinkHint) && fShouldHelpResize(rs) {
			b.Unlock()
			m.helpCopyAndWait(rs)
		} else if rs.hint == mapRebuildBlockWritersHint {
			b.Unlock()
			rs.latch.Wait()
		} else {
			break
		}
		b.Lock()
	}
	if loadPtr(&m.table) != unsafe.Pointer(table) {
		b.Unlock()
		return false
	}
	return true
}

// computeRangeRemaining walks the remaining roots and overflow nodes of the
// retired table lock-free, then applies yield through the current table.
// Only deletions made on the replacement table can trigger a shrink at the end.
//
//go:noinline
func (m *FunnelMap[K, V]) computeRangeRemaining(
	old *funnelTable[K, V],
	start uintptr,
	node *skipNode[K, V],
	yield func(e *MapEntry[K, V]) bool,
) {
	var deletedFrom, deletedOn *funnelTable[K, V]
	deleted := false
	shouldContinue := true
	fn := func(e *MapEntry[K, V]) {
		if !e.Loaded() {
			return
		}
		shouldContinue = yield(noEscape(e))
		if e.op == deleteOp && m.shrinkOn {
			deleted = true
			deletedOn = (*funnelTable[K, V])(loadPtr(&m.table))
		}
	}

	apply := func(keyPtr *K) bool {
		if *keyPtr != *keyPtr {
			return true
		}
		m.compute(keyPtr, nil, fn, computeSkipIfNotFound)
		if deleted {
			cur := (*funnelTable[K, V])(loadPtr(&m.table))
			if cur == deletedOn || (deletedOn != nil && cur.mask < deletedOn.mask) {
				deletedFrom = cur
			}
			deleted = false
		}
		return shouldContinue
	}

	for i := start; i <= old.mask; i++ {
		b := old.buckets.At(i)
		meta := loadUint64(&b.meta)
		if meta&fMetaMask == 0 {
			continue
		}
		if deletedFrom != nil && loadPtr(&m.table) != unsafe.Pointer(deletedFrom) {
			deletedFrom = nil
		}
		for marked := meta & fMetaMask; marked != 0; marked &= marked - 1 {
			j := firstMarkedByteIndex(marked)
			ptr := loadPtr(b.At(j))
			if ptr == nil {
				continue
			}
			var keyPtr *K
			if cacheHash[K]() {
				keyPtr = &(*entryWithHash[K, V])(ptr).key
			} else {
				keyPtr = &(*entryNoHash[K, V])(ptr).key
			}
			if !apply(keyPtr) {
				goto done
			}
		}
	}
	if node == nil {
		if head := old.overflow.loadHead(); head != nil {
			node = head.next(0)
		}
	}
	for ; node != nil; node = node.next(0) {
		if !node.hasFlags(skipFlagLinked|skipFlagMarked, skipFlagLinked) {
			continue
		}
		if deletedFrom != nil && loadPtr(&m.table) != unsafe.Pointer(deletedFrom) {
			deletedFrom = nil
		}
		key := node.key
		if !apply(noEscape(&key)) {
			break
		}
	}
done:
	if deletedFrom != nil {
		m.shrinkIfNeeded(deletedFrom, automaticShrinkFit)
	}
}

// Only shrink the table we deleted from. tryResize rechecks the table and load
// after taking ownership, without retrying on a replacement table.
//
//go:noinline
func (m *FunnelMap[K, V]) shrinkIfNeeded(table *funnelTable[K, V], mode int) {
	if loadPtr(&m.rs) != nil || loadPtr(&m.table) != unsafe.Pointer(table) {
		return
	}
	tableLen := table.mask + 1
	if m.minLen < tableLen &&
		int(table.size.Value(0))+table.overflow.Size() < int(tableLen*fEntriesPerBucket/shrinkFraction) {
		m.tryResize(table, mapShrinkHint, mode)
	}
}

// Clear clears all key-value pairs from the map.
func (m *FunnelMap[K, V]) Clear() {
	table := (*funnelTable[K, V])(loadPtr(&m.table))
	if table == nil {
		return
	}
	m.rebuild(mapRebuildBlockWritersHint, func() {
		newTable := newFunnelTable[K, V](m.minLen)
		atomic.StorePointer(&m.table, unsafe.Pointer(newTable))
	})
}

// Grow preallocates space for sizeAdd additional entries based on the
// current live count. It does nothing if sizeAdd is non-positive or the
// table is already large enough.
//
// Call Grow before a batch of inserts. It does not raise the minimum set
// by [WithCapacity]. [FunnelMap.Shrink] or [WithAutoShrink] can reclaim
// this space, including during the batch.
func (m *FunnelMap[K, V]) Grow(sizeAdd int) {
	if sizeAdd <= 0 {
		return
	}
	if loadPtr(&m.table) == nil {
		m.slowInit()
	}
	m.doResize(mapGrowHint, sizeAdd)
}

// Shrink reduces the table to fit the current live entries, subject to
// the minimum set by [WithCapacity]. It can reclaim space reserved by
// [FunnelMap.Grow] and works whether or not [WithAutoShrink] is enabled.
func (m *FunnelMap[K, V]) Shrink() {
	table := (*funnelTable[K, V])(loadPtr(&m.table))
	if table == nil || table.mask+1 <= m.minLen {
		return
	}
	m.doResize(mapShrinkHint, 0)
}

// Recheck the current table and both its inline and overflow counts after
// taking resize ownership. A queued request may have waited for Clear.
func (m *FunnelMap[K, V]) resizeLen(table *funnelTable[K, V], hint mapRebuildHint, sizeAdd int) uintptr {
	tableLen := table.mask + 1
	// Clamp the combined count before adding the requested grow reserve.
	// Independent samples of inline and overflow counts can look negative.
	size := max(int(table.size.Value(0))+table.overflow.Size(), 0)
	if sizeAdd < 0 {
		if hint == mapGrowHint && size >= table.growCap {
			return tableLen << 1
		}
		if hint == mapShrinkHint && tableLen > m.minLen && size < int(tableLen*fEntriesPerBucket/shrinkFraction) {
			if sizeAdd == automaticShrinkFit {
				// Target at most half of growCap so bulk deletes drop multiple
				// levels in one rebuild without landing right next to growCap.
				return min(max(fCalcTableLen(size*2), m.minLen), tableLen>>1)
			}
			return tableLen >> 1
		}
		return tableLen
	}
	target := max(fCalcTableLen(size+sizeAdd), m.minLen)
	if hint == mapGrowHint {
		return max(target, tableLen)
	}
	return min(target, tableLen)
}

func (m *FunnelMap[K, V]) doResize(
	hint mapRebuildHint,
	sizeAdd int,
) {
	for {
		table := (*funnelTable[K, V])(loadPtr(&m.table))
		if m.resizeLen(table, hint, sizeAdd) == table.mask+1 {
			return
		}
		// Help finishing rebuild if needed
		if rs := (*funnelRebuildState)(loadPtr(&m.rs)); rs != nil {
			switch rs.hint {
			case mapGrowHint, mapShrinkHint:
				if fShouldHelpResize(rs) {
					m.helpCopyAndWait(rs)
				} else {
					runtime.Gosched()
					continue
				}
			default:
				rs.latch.Wait()
			}
			continue
		}

		if m.tryResize(table, hint, sizeAdd) {
			return
		}
	}
}

// CloneTo copies all key-value pairs from this map to the destination map.
// The destination map is cleared before copying.
//
// Parameters:
//   - clone: The destination map to copy into. Must not be nil.
//
// Notes:
//   - This operation is not atomic with respect to concurrent modifications.
//   - The destination map will have the same configuration as the source.
//   - The destination map is cleared before copying to ensure a clean state.
func (m *FunnelMap[K, V]) CloneTo(clone *FunnelMap[K, V]) {
	clone.Clear()
	table := (*funnelTable[K, V])(loadPtr(&m.table))
	if table == nil {
		return
	}
	clone.intKey = m.intKey
	clone.shrinkOn = m.shrinkOn
	clone.seed = m.seed
	clone.keyHash = m.keyHash
	clone.valEqual = m.valEqual
	clone.canDedup = m.canDedup
	clone.minLen = m.minLen
	totalSize := int(table.size.Value(0)) + table.overflow.Size()
	newLen := max(fCalcTableLen(totalSize), m.minLen)
	newTable := newFunnelTable[K, V](newLen)
	atomic.StorePointer(&clone.table, unsafe.Pointer(newTable))
	for k, v := range m.All() {
		clone.Store(k, v)
	}
}

// rebuild reorganizes the map. Only these hints are supported:
//   - mapRebuildAllowWritersHint: allows concurrent reads/writes
//   - mapRebuildBlockWritersHint: allows concurrent reads
func (m *FunnelMap[K, V]) rebuild(
	hint mapRebuildHint,
	fn func(),
) {
	for {
		// Help finishing rebuild if needed
		if rs := (*funnelRebuildState)(loadPtr(&m.rs)); rs != nil {
			switch rs.hint {
			case mapGrowHint, mapShrinkHint:
				if fShouldHelpResize(rs) {
					m.helpCopyAndWait(rs)
				} else {
					runtime.Gosched()
					continue
				}
			default:
				rs.latch.Wait()
			}
		}

		if rs := m.beginRebuild(hint); rs != nil {
			fn()
			m.endRebuild(rs)
			return
		}
	}
}

// slowInit may be called concurrently by multiple goroutines, so it requires
// synchronization with a "lock" mechanism.
//
//go:noinline
func (m *FunnelMap[K, V]) slowInit() *funnelTable[K, V] {
	rs := m.beginRebuild(mapRebuildBlockWritersHint)
	if rs == nil {
		// Another goroutine is initializing, wait for it to complete
		rs = (*funnelRebuildState)(loadPtr(&m.rs))
		if rs != nil {
			rs.latch.Wait()
		}
		// Now the table should be initialized
		return (*funnelTable[K, V])(loadPtr(&m.table))
	}

	// Although the table is always changed when rs is not nil,
	// it might have been changed before that.
	table := (*funnelTable[K, V])(loadPtr(&m.table))
	if table != nil {
		m.endRebuild(rs)
		return table
	}

	// Perform initialization
	var cfg MapConfig
	table = m.init(&cfg)
	m.endRebuild(rs)
	return table
}

func (m *FunnelMap[K, V]) beginRebuild(hint mapRebuildHint) *funnelRebuildState {
	if loadPtr(&m.rs) != nil {
		return nil
	}
	rs := &funnelRebuildState{hint: hint}
	if !atomic.CompareAndSwapPointer(&m.rs, nil, unsafe.Pointer(rs)) {
		return nil
	}
	return rs
}

func (m *FunnelMap[K, V]) endRebuild(rs *funnelRebuildState) {
	atomic.StorePointer(&m.rs, nil)
	rs.latch.Open()
}

//go:noinline
func (m *FunnelMap[K, V]) tryResize(table *funnelTable[K, V], hint mapRebuildHint, sizeAdd int) bool {
	if (*funnelTable[K, V])(loadPtr(&m.table)) != table {
		return false
	}
	rs := m.beginRebuild(hint)
	if rs == nil {
		return false
	}

	if (*funnelTable[K, V])(loadPtr(&m.table)) != table {
		m.endRebuild(rs)
		return false
	}
	tableLen := table.mask + 1
	newLen := m.resizeLen(table, hint, sizeAdd)
	if newLen == tableLen {
		m.endRebuild(rs)
		return true
	}

	rs.chunks, rs.chunkSz = mapResizeChunks(tableLen, newLen, maxProcs())
	rs.oldTable = unsafe.Pointer(table)
	newTable := newFunnelTable[K, V](newLen)
	atomic.StorePointer(&rs.newTable, unsafe.Pointer(newTable))
	m.helpCopyAndWait(rs)
	return true
}

//go:noinline
func (m *FunnelMap[K, V]) helpCopyAndWait(rs *funnelRebuildState) {
	newTable := (*funnelTable[K, V])(loadPtr(&rs.newTable))
	for newTable == nil {
		newTable = (*funnelTable[K, V])(loadPtr(&rs.newTable))
		if newTable == nil {
			if (*funnelRebuildState)(loadPtr(&m.rs)) != rs {
				return
			}
			runtime.Gosched()
		}
	}
	newLen := newTable.mask + 1
	oldTable := (*funnelTable[K, V])(rs.oldTable)
	oldLen := oldTable.mask + 1
	chunks := rs.chunks
	chunkSz := rs.chunkSz
	baseLen := min(newLen, oldLen)
	for {
		process := atomic.AddUint32(&rs.process, 1)
		if process > chunks {
			// Wait copying completed
			rs.latch.Wait()
			return
		}
		process--
		start := uintptr(process) * chunkSz
		m.copyBucket(oldTable, start, start+chunkSz, oldLen, baseLen, newTable)
		if atomic.AddUint32(&rs.completed, 1) == chunks {
			m.copyBucketWithOverflow(oldTable, newTable)
			atomic.StorePointer(&m.table, unsafe.Pointer(newTable))
			m.endRebuild(rs)
			return
		}
	}
}

func (m *FunnelMap[K, V]) copyBucket(
	table *funnelTable[K, V],
	start, end uintptr,
	oldLen, baseLen uintptr,
	newTable *funnelTable[K, V],
) {
	// Copiers write destination buckets without locking them. Keep the low
	// bits from i because Go can hash the same NaN differently on each call.
	// Only the routing bits added by a grow may come from the new hash.
	growMask := newTable.mask &^ (baseLen - 1)
	var copiedInline uintptr
	for i := start; i < end; i++ {
		// Visit all source buckets that map to this destination bucket.
		// In Grow, runs once. In Shrink, runs twice (usually).
		for srcIdx := i; srcIdx < oldLen; srcIdx += baseLen {
			srcB := table.buckets.At(srcIdx)
			srcB.Lock()
			b := srcB
			meta := loadUint64Fast(&b.meta)
			for marked := meta & fMetaMask; marked != 0; marked &= marked - 1 {
				j := firstMarkedByteIndex(marked)
				ePtr := *b.At(j)
				// Preserve the fingerprint stored when the entry was inserted.
				// Shrinking folds all source buckets in this group into i.
				h2v := uint8(meta >> ((j & 7) << 3))
				idx := i
				if growMask != 0 {
					var hash uintptr
					switch {
					case cacheHash[K]():
						hash = (*entryWithHash[K, V])(ePtr).hash
					case m.intKey:
						hash = intHash[K](noescape(unsafe.Pointer(&(*entryNoHash[K, V])(ePtr).key)))
					default:
						hash = m.keyHash(noescape(unsafe.Pointer(&(*entryNoHash[K, V])(ePtr).key)), m.seed)
					}
					h1v := h1(hash)
					if m.intKey {
						h1v = hash / fEntriesPerBucket
					}
					idx |= h1v & growMask
				}
				destB := newTable.buckets.At(idx)
				// Append entry to the destination bucket
				destMeta := destB.meta
				if empty := (^destMeta) & fMetaMask; empty != 0 {
					emptyIdx := firstMarkedByteIndex(empty)
					destB.meta = setByte(destMeta, h2v, emptyIdx)
					*destB.At(emptyIdx) = ePtr
					copiedInline++
				} else {
					destB.meta = destMeta | opNextMask
					if cacheHash[K]() {
						e := (*entryWithHash[K, V])(ePtr)
						newTable.overflow.Store(e.key, e.val)
					} else {
						e := (*entryNoHash[K, V])(ePtr)
						newTable.overflow.Store(e.key, e.val)
					}
				}
			}
			srcB.Unlock()
		}
	}
	if copiedInline != 0 {
		newTable.size.Add(0, copiedInline)
	}
}

func (m *FunnelMap[K, V]) copyBucketWithOverflow(table *funnelTable[K, V], newTable *funnelTable[K, V]) {
	var copied uintptr
	for k, v := range table.overflow.All() {
		var hash uintptr
		var h1v uintptr
		var h2v uint8
		if m.intKey {
			hash = intHash[K](noescape(unsafe.Pointer(&k)))
			h1v = hash / fEntriesPerBucket
			h2v = h2(hash ^ (hash >> 16))
		} else {
			hash = m.keyHash(noescape(unsafe.Pointer(&k)), m.seed)
			h1v = h1(hash)
			h2v = h2(hash)
		}
		idx := newTable.mask & h1v
		destB := newTable.buckets.At(idx)

		destMeta := destB.meta
		if empty := (^destMeta) & fMetaMask; empty != 0 {
			emptyIdx := firstMarkedByteIndex(empty)
			destB.meta = setByte(destMeta, h2v, emptyIdx)
			var newEntry unsafe.Pointer
			if cacheHash[K]() {
				newEntry = unsafe.Pointer(&entryWithHash[K, V]{hash: hash, key: k, val: v})
			} else {
				newEntry = unsafe.Pointer(&entryNoHash[K, V]{key: k, val: v})
			}
			*destB.At(emptyIdx) = newEntry
			copied++
		} else {
			destB.meta = destMeta | opNextMask
			newTable.overflow.Store(k, v)
		}
	}
	if copied != 0 {
		newTable.size.Add(0, copied)
	}
}

//go:nosplit
func (b *funnelBucket) At(i uintptr) *unsafe.Pointer {
	return (*unsafe.Pointer)(
		unsafe.Add(
			unsafe.Pointer(&b.entries),
			i*unsafe.Sizeof(unsafe.Pointer(nil)),
		),
	)
}

// Lock acquires a spinlock for the bucket using embedded metadata.
// Uses atomic operations on the meta field to avoid false sharing overhead.
// Implements optimistic locking with fallback to spinning.
func (b *funnelBucket) Lock() {
	// Inline BitLockUint64(&b.meta, opLockMask)
	cur := atomic.LoadUint64(&b.meta)
	if !atomic.CompareAndSwapUint64(&b.meta, cur&^opLockMask, cur|opLockMask) {
		slowBitLockUint64(&b.meta, opLockMask)
	}
}

//go:nosplit
func (b *funnelBucket) Unlock() {
	BitUnlockUint64Fast(&b.meta, opLockMask)
}

//go:nosplit
func (b *funnelBucket) UnlockWithMeta(meta uint64) {
	BitUnlockWithStoreUint64(&b.meta, opLockMask, meta)
}

const (
	// fEntriesPerBucket defines the number of per-bucket entry pointers.
	// Computed at compile time to avoid padding while packing buckets
	// tightly within cache lines.
	//
	// Calculation:
	//   ptrSize  = sizeof(unsafe.Pointer)
	//   overhead = 8(meta) + ptrSize(next)
	//   target   = min(CacheLineSize, base)
	//   base     = 32 on 32-bit, 64 on 64-bit
	//   entries  = min(7, (target - overhead) / ptrSize)
	//
	// Rationale:
	//   - 64-bit: bucket size becomes 64B → 1/2/4 buckets per
	//     64/128/256B cache line, with no per-bucket padding.
	//   - 32-bit: bucket size becomes 32B → 2/4/8 buckets per
	//     64/128/256B cache line, also without padding.
	//
	// Example outcomes (cacheLineSize → entriesPerBucket):
	//   64bit: 32B → 3; 64B → 7; 128B → 7; 256B → 7
	//   32bit: 32B → 6; 64B → 6; 128B → 6; 256B → 6
	fBucketOverhead = unsafe.Sizeof(struct {
		meta uint64
	}{})
	fMaxBucketBytes   = min(cacheLineSize, 32+32*(pointerSize/8))
	fEntriesPerBucket = min(7, (fMaxBucketBytes-fBucketOverhead)/pointerSize)

	// Metadata constants for bucket entry management
	fMetaMask uint64 = 0x8080808080808080 >> (64 - min(fEntriesPerBucket*8, 64))
)

//go:nosplit
func fMarkZeroBytes(w uint64) uint64 {
	return (w - 0x0101010101010101) &^ w & fMetaMask
}

//go:nosplit
func fCalcTableLen(capacity int) uintptr {
	tableLen := uintptr(minTableLen)
	const minThreshold = int(float64(minTableLen*fEntriesPerBucket) * loadFactor)
	if capacity >= minThreshold {
		const invFactor = 1.0 / (float64(fEntriesPerBucket) * loadFactor)
		// +entriesPerBucket-1 is used to compensate for calculation
		// inaccuracies
		tableLen = nextPowOf2(
			uintptr(float64(uintptr(capacity)+fEntriesPerBucket-1) * invFactor),
		)
	}
	return tableLen
}

//go:nosplit
func fShouldHelpResize(rs *funnelRebuildState) bool {
	return !funnelEnableStoreInGrow || loadPtr(&rs.newTable) != nil
}

//go:noinline
func panicFunnelMapCompareAndSwapValueNotComparable() {
	panic("called CompareAndSwap when value is not of comparable type")
}

//go:noinline
func panicFunnelMapCompareAndDeleteValueNotComparable() {
	panic("called CompareAndDelete when value is not of comparable type")
}
