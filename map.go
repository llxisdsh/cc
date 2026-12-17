package cc

import (
	"math/rand/v2"
	"runtime"
	"sync/atomic"
	"unsafe"
)

// mapPruneOverflowBuckets unlinks empty overflow buckets, keeping a reusable
// tail behind a full bucket. Set to false to retain the chain on delete.
const mapPruneOverflowBuckets = true

// Map is a high-performance concurrent map implementation that is fully
// compatible with sync.Map API and significantly outperforms sync.Map in
// most scenarios.
//
// Core advantages:
//   - Lock-free reads, fine-grained locking for writes
//   - Zero-value ready with lazy initialization
//   - Custom hash and value comparison function support
//   - Rich batch operations and functional extensions
//
// Usage recommendations:
//   - Direct declaration: var m Map[string, int]
//   - Pre-allocate capacity: NewMap(WithCapacity(1000))
//
// Notes:
//   - Map must not be copied after first use.
//   - Callbacks under write/rebuild locks must return normally; see [Map.Compute]
//     and [Map.Rebuild] for panic constraints.
type Map[K comparable, V any] struct {
	_        noCopy
	table    unsafe.Pointer // [*mapTable]
	intKey   bool
	canDedup bool
	shrinkOn bool // [WithAutoShrink]
	seed     uintptr
	keyHash  HashFunc
	valEqual EqualFunc
	rs       unsafe.Pointer // [*rebuildState]
	minLen   uintptr        // [WithCapacity]
	growths  uint32
	shrinks  uint32
}

// rebuildState represents the current state of a resizing operation
type rebuildState struct {
	hint      mapRebuildHint
	chunks    uint32  // number of chunks for resizing
	chunkSz   uintptr // size of each chunk for resizing
	latch     Latch
	oldTable  unsafe.Pointer // [*mapTable]
	newTable  unsafe.Pointer // [*mapTable]
	process   uint32         // atomic
	completed uint32         // atomic
}

// mapTable represents the internal hash table structure.
type mapTable struct {
	buckets   unsafeSlice[bucket]
	mask      uintptr
	stripeCap int
	growCap   int
	size      PooledLocalCounterN
}

// bucket represents a hash table bucket with cache-line alignment.
type bucket struct {
	// meta: metadata for fast entry lookups, must be 64-bit aligned
	_       [0]atomic.Uint64
	meta    uint64
	entries [entriesPerBucket]unsafe.Pointer // [*entryNoHash or *entryWithHash]
	next    unsafe.Pointer                   // [*bucket]
}

// A reader may have sampled the old next bit before a tail was removed.
// This shared, immutable bucket lets it finish the walk safely.
var mapChainEnd bucket

// pruneEmpty runs under the root lock. Leave the removed bucket's next
// link intact so readers already inside it can reach the rest of the chain.
func (b *bucket) pruneEmpty(prev *bucket, meta uint64) {
	if meta&opNextMask != 0 {
		storePtr(&prev.next, b.next)
		return
	}
	prevMeta := loadUint64Fast(&prev.meta)
	if prevMeta&metaMask == metaMask {
		// Keep one reusable tail while its predecessor is full. This saves
		// an allocation when a key toggles at the end of a full chain.
		return
	}
	storePtr(&prev.next, unsafe.Pointer(&mapChainEnd))
	storeUint64(&prev.meta, prevMeta&^opNextMask)
}

// Deleting a slot makes an empty tail unnecessary. Test the link bit first
// so unchained buckets skip the fullness check. Only a full bucket can
// retain an empty tail, so a non-full bucket need not read its successor.
func (b *bucket) trimSpare(meta uint64) uint64 {
	if mapPruneOverflowBuckets && meta&opNextMask != 0 && (^meta)&metaMask == 0 &&
		loadUint64Fast(&(*bucket)(b.next).meta) == metaEmpty {
		storePtr(&b.next, unsafe.Pointer(&mapChainEnd))
		return meta &^ opNextMask
	}
	return meta
}

// NewMap creates a new Map instance. Direct initialization is also
// supported.
//
// Parameters:
//   - options: configuration options (WithCapacity, WithKeyHasher, etc.)
func NewMap[K comparable, V any](
	options ...func(*MapConfig),
) *Map[K, V] {
	m := &Map[K, V]{}
	m.withOptions(options...)
	return m
}

// withOptions initializes the Map instance using variadic option
// parameters. This is a convenience method that allows configuring Map
// through the functional options pattern.
//
// Configuration Priority (highest to lowest):
//   - Explicit With* functions (WithKeyHasher, WithValueEqual)
//   - Interface implementations (IHashFunc, IEqualFunc)
//   - Default built-in implementations (defaultHasher) - fallback
//
// Parameters:
//   - options: configuration option functions such as WithCapacity,
//     WithAutoShrink, WithKeyHasher, WithValueEqual, etc.
//
// Usage example:
//
//	m.withOptions(WithCapacity(1000), WithAutoShrink())
//
// Notes:
//   - This function is not thread-safe and should only be called before Map
//     is used
//   - If this function is not called, Map will use default configuration
//   - The behavior of calling this function multiple times is undefined
func (m *Map[K, V]) withOptions(
	options ...func(*MapConfig),
) {
	var cfg MapConfig

	// parse options
	for _, o := range options {
		o(noEscape(&cfg))
	}
	m.init(noEscape(&cfg))
}

func (m *Map[K, V]) init(
	cfg *MapConfig,
) *mapTable {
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
	newLen := calcTableLen(cfg.capacity)
	m.minLen = newLen
	m.shrinkOn = cfg.autoShrink
	newTable := newMapTable(newLen, maxProcs())
	atomic.StorePointer(&m.table, unsafe.Pointer(newTable))
	return newTable
}

func newMapTable(tableLen, cpus uintptr) *mapTable {
	const capFactor = float64(entriesPerBucket) * loadFactor
	growCap := int(float64(tableLen) * capFactor)
	activeSizeSlots := cpus
	return &mapTable{
		buckets:   makeUnsafeSlice[bucket](tableLen),
		mask:      tableLen - 1,
		size:      NewPooledLocalCounterN(1),
		stripeCap: (growCap + int(activeSizeSlots) - 1) / int(activeSizeSlots),
		growCap:   growCap,
	}
}

// Load retrieves a value for the given key, compatible with `sync.Map`.
//
//go:nosplit
func (m *Map[K, V]) Load(key K) (value V, ok bool) {
	table := (*mapTable)(loadPtr(&m.table))
	if table == nil {
		return *new(V), false
	}

	var hash uintptr
	var h1v uintptr
	var h2v uint8
	if m.intKey {
		hash = intHash[K](noescape(unsafe.Pointer(&key)))
		h1v = hash / entriesPerBucket
		h2v = h2(hash ^ (hash >> 16))
	} else {
		hash = m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h1v = h1(hash)
		h2v = h2(hash)
	}
	h2w := broadcast(h2v)
	idx := table.mask & h1v
	for b := table.buckets.At(idx); ; b = (*bucket)(loadPtr(&b.next)) {
		meta := loadUint64(&b.meta)
		for marked := markZeroBytes(meta ^ h2w); marked != 0; marked &= marked - 1 {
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
		if meta&opNextMask == 0 {
			return *new(V), false
		}
	}
}

// Store inserts or updates a key-value pair, compatible with `sync.Map`.
func (m *Map[K, V]) Store(key K, value V) {
	table := (*mapTable)(loadPtr(&m.table))
	if table == nil {
		table = m.slowInit()
	}

	var hash uintptr
	var h1v uintptr
	var h2v uint8
	if m.intKey {
		hash = intHash[K](noescape(unsafe.Pointer(&key)))
		h1v = hash / entriesPerBucket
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
		for b := root; ; b = (*bucket)(loadPtr(&b.next)) {
			meta := loadUint64(&b.meta)
			for marked := markZeroBytes(meta ^ h2w); marked != 0; marked &= marked - 1 {
				j := firstMarkedByteIndex(marked)
				if ePtr := loadPtr(b.At(j)); ePtr != nil {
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
			if meta&opNextMask == 0 {
				break
			}
		}
	}

slowPath:
	root.Lock()

	// This is the first check, checking if there is a rebuild operation in
	// progress after acquiring the bucket lock
	if rs := (*rebuildState)(loadPtr(&m.rs)); rs != nil {
		switch rs.hint {
		case mapGrowHint, mapShrinkHint:
			if loadPtr(&rs.newTable) != nil {
				root.Unlock()
				m.helpCopyAndWait(rs)
				table = (*mapTable)(loadPtr(&m.table))
				idx = table.mask & h1v
				root = table.buckets.At(idx)
				goto slowPath
			}
		case mapRebuildBlockWritersHint:
			root.Unlock()
			rs.latch.Wait()
			table = (*mapTable)(loadPtr(&m.table))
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
	if newTable := (*mapTable)(loadPtr(&m.table)); table != newTable {
		root.Unlock()
		table = newTable
		idx = table.mask & h1v
		root = table.buckets.At(idx)
		goto slowPath
	}

	var (
		emptyM uint64
		emptyB *bucket
		emptyI uintptr
	)
	// Build the replacement entry after resize/table validation. Moving this
	// before the bucket lock can shorten the critical section for distributed
	// writers, but it also front-loads allocation pressure on hot buckets and
	// retry paths; benchmarks showed that tradeoff is not a stable win.
	var newEntry unsafe.Pointer
	if cacheHash[K]() {
		newEntry = unsafe.Pointer(&entryWithHash[K, V]{hash: hash, key: key, val: value})
	} else {
		newEntry = unsafe.Pointer(&entryNoHash[K, V]{key: key, val: value})
	}
	lastB := root
	for {
		meta := loadUint64Fast(&lastB.meta)
		for marked := markZeroBytes(meta ^ h2w); marked != 0; marked &= marked - 1 {
			j := firstMarkedByteIndex(marked)
			ePtr := *lastB.At(j)
			if ePtr != nil {
				// Update
				if cacheHash[K]() {
					e := (*entryWithHash[K, V])(ePtr)
					if e.hash == hash && e.key == key {
						storePtr(lastB.At(j), newEntry)
						root.Unlock()
						return
					}
				} else {
					if (*entryNoHash[K, V])(ePtr).key == key {
						storePtr(lastB.At(j), newEntry)
						root.Unlock()
						return
					}
				}
			}
		}
		if emptyB == nil {
			if empty := (^meta) & metaMask; empty != 0 {
				emptyM, emptyB, emptyI = meta, lastB, firstMarkedByteIndex(empty)
			}
		}
		if meta&opNextMask == 0 {
			break
		}
		lastB = (*bucket)(lastB.next)
	}

	if emptyB == nil {
		// No empty slot found, create new bucket and insert
		storePtr(&lastB.next, unsafe.Pointer(&bucket{
			meta: setByte(metaEmpty, h2v, 0),
			entries: [entriesPerBucket]unsafe.Pointer{
				newEntry,
			},
		}))
		if lastB == root {
			root.UnlockWithMeta(loadUint64Fast(&lastB.meta) | opNextMask)
		} else {
			storeUint64(&lastB.meta, loadUint64Fast(&lastB.meta)|opNextMask)
			root.Unlock()
		}

		// Check if the table needs to grow
		localSize := int(table.size.Add(0, 1))
		if localSize >= table.stripeCap {
			if loadPtr(&m.rs) == nil {
				if int(table.size.Value(0)) >= table.growCap {
					m.tryResize(table, mapGrowHint, automaticResize)
				}
			}
		}
		return
	}

	// Insert into empty slot
	// publish pointer first, then meta; readers check meta before
	// pointer so they won't observe a partially-initialized entry,
	// and this reduces the window where meta is visible but pointer is
	// still nil
	storePtr(emptyB.At(emptyI), newEntry)
	newMeta := setByte(emptyM, h2v, emptyI)
	if emptyB == root {
		root.UnlockWithMeta(newMeta)
	} else {
		storeUint64(&emptyB.meta, newMeta)
		root.Unlock()
	}
	table.size.Add(0, 1)
}

// LoadOrStore retrieves an existing value or stores a new one if the key
// doesn't exist, compatible with `sync.Map`.
func (m *Map[K, V]) LoadOrStore(key K, value V) (actual V, loaded bool) {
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
func (m *Map[K, V]) LoadOrStoreFn(
	key K,
	newValueFn func() V,
) (actual V, loaded bool) {
	fn := func(e *MapEntry[K, V]) {
		if e.Loaded() {
			return
		}
		e.Update(newValueFn())
	}
	return m.computeEntry(&key, fn, computeInit|computeSkipIfFound)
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
func (m *Map[K, V]) LoadAndUpdate(key K, value V) (previous V, loaded bool) {
	return m.compute(&key, &value, nil, computeSkipIfNotFound|computeUsesValue)
}

// LoadAndDelete retrieves the value for a key and deletes it from the map.
// compatible with `sync.Map`.
func (m *Map[K, V]) LoadAndDelete(key K) (previous V, loaded bool) {
	return m.compute(&key, nil, nil, computeSkipIfNotFound|computeUsesValue)
}

// Swap stores a key-value pair and returns the previous value if any.
// compatible with `sync.Map`.
func (m *Map[K, V]) Swap(key K, value V) (previous V, loaded bool) {
	return m.compute(&key, &value, nil, computeInit|computeUsesValue)
}

// Delete removes a key-value pair.
// compatible with `sync.Map`.
func (m *Map[K, V]) Delete(key K) {
	m.compute(&key, nil, nil, computeSkipIfNotFound|computeUsesValue)
}

// CompareAndSwap atomically replaces an existing value with a new value.
// If the existing value matches the expected value, compatible with `sync.Map`.
func (m *Map[K, V]) CompareAndSwap(key K, old V, new V) (swapped bool) {
	table := (*mapTable)(loadPtr(&m.table))
	if table == nil {
		return false
	}
	if !m.canDedup {
		if m.valEqual == nil {
			panicMapCompareAndSwapValueNotComparable()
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
	m.computeEntry(&key, fn, computeSkipIfNotFound)
	return swapped
}

// CompareAndDelete atomically deletes an existing entry.
// If its value matches the expected value, compatible with `sync.Map`.
func (m *Map[K, V]) CompareAndDelete(key K, old V) (deleted bool) {
	table := (*mapTable)(loadPtr(&m.table))
	if table == nil {
		return false
	}
	if !m.canDedup {
		if m.valEqual == nil {
			panicMapCompareAndDeleteValueNotComparable()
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
	m.computeEntry(&key, fn, computeSkipIfNotFound)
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
// Notes:
//   - Unlocking is not deferred for performance. fn must return normally;
//     recover inside fn if needed, not around Compute. Recovery does not roll back
//     entry changes. An escaping panic leaves the bucket locked.
func (m *Map[K, V]) Compute(
	key K,
	fn func(e *MapEntry[K, V]),
) (actual V, loaded bool) {
	return m.computeEntry(&key, fn, computeInit)
}

// Keep the callback separate from values stored in heap entries so a caller
// can keep a read-only closure on its stack.
func (m *Map[K, V]) computeEntry(key *K, fn func(*MapEntry[K, V]), flags computeFlags) (V, bool) {
	return m.compute(key, nil, fn, flags)
}

func (m *Map[K, V]) compute(
	key *K,
	val *V,
	fn func(*MapEntry[K, V]),
	flags computeFlags,
) (actual V, loaded bool) {
	table := (*mapTable)(loadPtr(&m.table))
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
		h1v = hash / entriesPerBucket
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
		b := root
		for {
			meta := loadUint64(&b.meta)
			for marked := markZeroBytes(meta ^ h2w); marked != 0; marked &= marked - 1 {
				j := firstMarkedByteIndex(marked)
				if ePtr := loadPtr(b.At(j)); ePtr != nil {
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
			if meta&opNextMask == 0 {
				break
			}
			b = (*bucket)(loadPtr(&b.next))
		}
		// Key not found in fast path
		if flags&computeSkipIfNotFound != 0 {
			return *new(V), false
		}
	}

slowPath:
	root.Lock()

	// This is the first check, checking if there is a rebuild operation in
	// progress after acquiring the bucket lock
	if flags&computeIgnoreHint == 0 {
		if rs := (*rebuildState)(loadPtr(&m.rs)); rs != nil {
			switch rs.hint {
			case mapGrowHint, mapShrinkHint:
				if loadPtr(&rs.newTable) != nil {
					root.Unlock()
					m.helpCopyAndWait(rs)
					table = (*mapTable)(loadPtr(&m.table))
					idx = table.mask & h1v
					root = table.buckets.At(idx)
					goto slowPath
				}
			case mapRebuildBlockWritersHint:
				root.Unlock()
				rs.latch.Wait()
				table = (*mapTable)(loadPtr(&m.table))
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
	if newTable := (*mapTable)(loadPtr(&m.table)); table != newTable {
		root.Unlock()
		table = newTable
		idx = table.mask & h1v
		root = table.buckets.At(idx)
		goto slowPath
	}

	var (
		meta   uint64
		j      uintptr
		emptyM uint64
		emptyB *bucket
		emptyI uintptr
		prev   *bucket
	)
	it := MapEntry[K, V]{entry: entryNoHash[K, V]{key: *key}}
	lastB := root
findLoop:
	for {
		meta = loadUint64Fast(&lastB.meta)
		for marked := markZeroBytes(meta ^ h2w); marked != 0; marked &= marked - 1 {
			j = firstMarkedByteIndex(marked)
			ePtr := *lastB.At(j)
			if ePtr != nil {
				if cacheHash[K]() {
					e := (*entryWithHash[K, V])(ePtr)
					if e.hash == hash && e.key == *key {
						it.entry.val, it.loaded = e.val, true
						break findLoop
					}
				} else {
					if (*entryNoHash[K, V])(ePtr).key == *key {
						it.entry.val, it.loaded = (*entryNoHash[K, V])(ePtr).val, true
						break findLoop
					}
				}
			}
		}
		if emptyB == nil {
			if empty := (^meta) & metaMask; empty != 0 {
				emptyM, emptyB, emptyI = meta, lastB, firstMarkedByteIndex(empty)
			}
		}
		if meta&opNextMask == 0 {
			break
		}
		prev, lastB = lastB, (*bucket)(lastB.next)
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
		// Update
		var newEntry unsafe.Pointer
		if cacheHash[K]() {
			newEntry = unsafe.Pointer(&entryWithHash[K, V]{hash: hash, key: *key, val: it.entry.val})
		} else {
			newEntry = unsafe.Pointer(&entryNoHash[K, V]{key: *key, val: it.entry.val})
		}
		if it.loaded {
			storePtr(lastB.At(j), newEntry)
			root.Unlock()
			return retV, it.loaded
		}
		if emptyB == nil {
			// No empty slot, create new bucket and insert
			storePtr(&lastB.next, unsafe.Pointer(&bucket{
				meta: setByte(metaEmpty, h2v, 0),
				entries: [entriesPerBucket]unsafe.Pointer{
					newEntry,
				},
			}))
			if lastB == root {
				root.UnlockWithMeta(meta | opNextMask)
			} else {
				storeUint64(&lastB.meta, meta|opNextMask)
				root.Unlock()
			}

			localSize := int(table.size.Add(0, 1))
			// Check if the table needs to grow
			if localSize >= table.stripeCap {
				if loadPtr(&m.rs) == nil {
					if int(table.size.Value(0)) >= table.growCap {
						m.tryResize(table, mapGrowHint, automaticResize)
					}
				}
			}
			return retV, it.loaded
		}
		// Insert into empty slot
		storePtr(emptyB.At(emptyI), newEntry)
		newMeta := setByte(emptyM, h2v, emptyI)
		if emptyB == root {
			root.UnlockWithMeta(newMeta)
		} else {
			storeUint64(&emptyB.meta, newMeta)
			root.Unlock()
		}
		table.size.Add(0, 1)
		return retV, it.loaded
	case deleteOp:
		if !it.loaded {
			root.Unlock()
			return retV, it.loaded
		}

		// Delete
		storePtr(lastB.At(j), nil)
		newMeta := setByte(lastB.trimSpare(meta), h2Empty, j)
		if lastB == root {
			root.UnlockWithMeta(newMeta)
		} else {
			storeUint64(&lastB.meta, newMeta)
			if mapPruneOverflowBuckets && newMeta&metaMask == 0 {
				lastB.pruneEmpty(prev, newMeta)
			}
			root.Unlock()
		}
		table.size.Add(0, ^uintptr(0))

		// Check if table shrinking is needed
		if m.shrinkOn {
			if newMeta&metaDataMask == metaEmpty {
				if loadPtr(&m.rs) == nil {
					tableLen := table.mask + 1
					if m.minLen < tableLen {
						size := int(table.size.Value(0))
						if size < int(tableLen*entriesPerBucket/shrinkFraction) {
							m.tryResize(table, mapShrinkHint, automaticResize)
						}
					}
				}
			}
		}
		return retV, it.loaded
	default:
		// cancelOp: no-op
		root.Unlock()
		return retV, it.loaded
	}
}

// Range compatible with `sync.Map`.
// Notes:
//   - The iteration directly traverses bucket data. The data is not guaranteed
//     to be real-time but provides eventual consistency.
//     In extreme cases, the same value may be traversed twice
//     (if it gets deleted and re-added later during iteration).
func (m *Map[K, V]) Range(yield func(key K, value V) bool) {
	table := (*mapTable)(loadPtr(&m.table))
	if table == nil {
		return
	}
	for i := uintptr(0); i <= table.mask; i++ {
		b := table.buckets.At(i)
		for {
			meta := loadUint64(&b.meta)
			for marked := meta & metaMask; marked != 0; marked &= marked - 1 {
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
			if meta&opNextMask == 0 {
				break
			}
			b = (*bucket)(loadPtr(&b.next))
		}
	}
}

// All compatible with `sync.Map`.
//
//go:nosplit
func (m *Map[K, V]) All() func(yield func(K, V) bool) {
	return m.Range
}

// Size returns the entry count summed across stripes. Concurrent inserts
// and deletes can change a stripe while the others are being read.
//
//go:nosplit
func (m *Map[K, V]) Size() int {
	table := (*mapTable)(loadPtr(&m.table))
	if table == nil {
		return 0
	}
	return max(int(table.size.Value(0)), 0)
}

// ToMap collects up to limit entries into a map[K]V.
// Omitting limit collects everything; limit <= 0 returns an empty map.
func (m *Map[K, V]) ToMap(limit ...int) map[K]V {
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
func (m *Map[K, V]) Entries() func(yield func(e *MapEntry[K, V]) bool) {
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
//   - Holds the current root-bucket lock during each callback and its update.
//   - After a resize or [Map.Rebuild], continues from the first unvisited
//     root. A table change does not repeat callbacks for earlier roots.
//   - Provides weakly consistent iteration: entries may be updated, added,
//     or removed concurrently, and may or may not be observed. A NaN
//     entry replaced after migration may be skipped.
//   - With [WithAutoShrink], deletions on the current table may trigger one
//     shrink after the scan. [MapRebuild.ComputeRange] skips this step.
//
// Parameters:
//   - yield: user function applied to each key-value pair.
//
// Keep yield short. It must return normally to release the root lock.
func (m *Map[K, V]) ComputeRange(yield func(e *MapEntry[K, V]) bool) {
	m.computeRange(yield, false)
}

func (m *Map[K, V]) computeRange(yield func(e *MapEntry[K, V]) bool, ignoreRebuildState bool) {
	table := (*mapTable)(loadPtr(&m.table))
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

scan:
	for i := range table.mask + 1 {
		root := table.buckets.At(i)
		// Zero metadata rules out an overflow chain and a locked root.
		// A public scan must still wait if Rebuild owns an empty table.
		if loadUint64(&root.meta) == metaEmpty && (ignoreRebuildState ||
			loadPtr(&m.rs) == nil && loadPtr(&m.table) == unsafe.Pointer(table)) {
			continue
		}
	retry:
		root.Lock()

		if !ignoreRebuildState {
			if rs := (*rebuildState)(loadPtr(&m.rs)); rs != nil {
				switch rs.hint {
				case mapGrowHint, mapShrinkHint:
					if loadPtr(&rs.newTable) != nil {
						root.Unlock()
						m.helpCopyAndWait(rs)
						m.computeRangeRemaining(table, i, yield)
						return
					}
				case mapRebuildBlockWritersHint:
					root.Unlock()
					rs.latch.Wait()
					goto retry
				default:
					// mapRebuildAllowWritersHint: allow concurrent writers
				}
			}

			if newTable := (*mapTable)(loadPtr(&m.table)); table != newTable {
				root.Unlock()
				m.computeRangeRemaining(table, i, yield)
				return
			}
		}

		var prev *bucket
		b := root
		for {
			nextPrev := b
			meta := loadUint64Fast(&b.meta)
			for marked := meta & metaMask; marked != 0; marked &= marked - 1 {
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
					meta = setByte(b.trimSpare(meta), h2Empty, j)
					storeUint64(&b.meta, meta)
					if mapPruneOverflowBuckets && prev != nil && meta&metaMask == 0 {
						b.pruneEmpty(prev, meta)
						// A removed middle bucket cannot be the next predecessor.
						nextPrev = prev
					}
					// The next callback may call Size.
					table.size.Add(0, ^uintptr(0))
				default:
					// cancelOp: no-op
				}

				if !shouldContinue {
					root.Unlock()
					break scan
				}
			}
			if meta&opNextMask == 0 {
				break
			}
			prev, b = nextPrev, (*bucket)(b.next)
		}
		root.Unlock()
	}
	if !ignoreRebuildState && atomic.LoadUint32(&shrinkState) == 2 {
		m.shrinkAfterRange(table)
	}
}

// Read candidates from the retired table as in Range. Only the live
// entry, rechecked under its root lock, may be passed to yield.
//
//go:noinline
func (m *Map[K, V]) computeRangeRemaining(
	table *mapTable, start uintptr, yield func(*MapEntry[K, V]) bool,
) {
	var deletedFrom *mapTable
scan:
	for i := start; i <= table.mask; i++ {
		for b := table.buckets.At(i); ; b = (*bucket)(loadPtr(&b.next)) {
			meta := loadUint64(&b.meta)
			if meta == metaEmpty {
				break
			}
			// Release a replaced table without polling it for empty roots.
			if deletedFrom != nil && loadPtr(&m.table) != unsafe.Pointer(deletedFrom) {
				deletedFrom = nil
			}
			for marked := meta & metaMask; marked != 0; marked &= marked - 1 {
				j := firstMarkedByteIndex(marked)
				old := loadPtr(b.At(j))
				if old == nil {
					continue
				}
				// copyBucket preserves the fingerprint, including for NaNs.
				tag := uint8(meta >> ((j & 7) << 3))
				if !m.computeRangeRemainingEntry(old, i, tag, yield, &deletedFrom) {
					break scan
				}
			}
			if meta&opNextMask == 0 {
				break
			}
		}
	}
	if deletedFrom != nil {
		m.shrinkAfterRange(deletedFrom)
	}
}

// NaN keys cannot be looked up by equality. Even across multiple resizes,
// copyBucket preserves the low bits shared by every table down to minLen.
func (t *mapTable) findRangePointer(old unsafe.Pointer, index, minLen uintptr, h2w uint64) *bucket {
	for i := index & (minLen - 1); i <= t.mask; i += minLen {
		root := t.buckets.At(i)
		for b := root; ; b = (*bucket)(loadPtr(&b.next)) {
			meta := loadUint64(&b.meta)
			for marked := markZeroBytes(meta ^ h2w); marked != 0; marked &= marked - 1 {
				if loadPtr(b.At(firstMarkedByteIndex(marked))) == old {
					return root
				}
			}
			if meta&opNextMask == 0 {
				break
			}
		}
	}
	return nil
}

func (m *Map[K, V]) computeRangeRemainingEntry(
	old unsafe.Pointer, index uintptr, tag uint8,
	yield func(*MapEntry[K, V]) bool, deletedFrom **mapTable,
) bool {
	var key *K
	var hash uintptr
	if cacheHash[K]() {
		e := (*entryWithHash[K, V])(old)
		key, hash = &e.key, e.hash
	} else {
		key = &(*entryNoHash[K, V])(old).key
	}
	byPointer := *key != *key
	switch {
	case m.intKey:
		hash = intHash[K](noescape(unsafe.Pointer(key)))
		index = hash / entriesPerBucket
	case !byPointer:
		if !cacheHash[K]() {
			hash = m.keyHash(noescape(unsafe.Pointer(key)), m.seed)
		}
		index = h1(hash)
	}
	h2w := broadcast(tag)
retry:
	table := (*mapTable)(loadPtr(&m.table))
	var root *bucket
	if byPointer {
		root = table.findRangePointer(old, index, m.minLen, h2w)
		if root == nil {
			if loadPtr(&m.table) != unsafe.Pointer(table) {
				goto retry
			}
			return true
		}
	} else {
		root = table.buckets.At(index & table.mask)
		// Avoid locking chains with no matching fingerprint after Clear or Delete.
		for b := root; ; b = (*bucket)(loadPtr(&b.next)) {
			meta := loadUint64(&b.meta)
			if markZeroBytes(meta^h2w) != 0 {
				break
			}
			if meta&opNextMask == 0 {
				return true
			}
		}
	}

	root.Lock()
	if rs := (*rebuildState)(loadPtr(&m.rs)); rs != nil {
		switch rs.hint {
		case mapGrowHint, mapShrinkHint:
			if loadPtr(&rs.newTable) != nil {
				root.Unlock()
				m.helpCopyAndWait(rs)
				goto retry
			}
		case mapRebuildBlockWritersHint:
			root.Unlock()
			rs.latch.Wait()
			goto retry
		}
	}
	if loadPtr(&m.table) != unsafe.Pointer(table) {
		root.Unlock()
		goto retry
	}

	var prev *bucket
	for b := root; ; prev, b = b, (*bucket)(b.next) {
		meta := loadUint64Fast(&b.meta)
		// A matching tag has its high bit set, so the locked slot is occupied.
		marked := markZeroBytes(meta ^ h2w)
		for ; marked != 0; marked &= marked - 1 {
			ptr := *b.At(firstMarkedByteIndex(marked))
			// Pointer identity also matches NaNs, which never compare equal.
			if ptr == old {
				break
			}
			if cacheHash[K]() {
				e := (*entryWithHash[K, V])(ptr)
				if e.hash == hash && e.key == *key {
					break
				}
			} else if (*entryNoHash[K, V])(ptr).key == *key {
				break
			}
		}
		if marked != 0 {
			j := firstMarkedByteIndex(marked)
			ptr := *b.At(j)
			// Equal keys may have different representations, e.g. +0 and -0.
			it := MapEntry[K, V]{loaded: true}
			if cacheHash[K]() {
				e := (*entryWithHash[K, V])(ptr)
				it.entry.key, it.entry.val = e.key, e.val
			} else {
				it.entry = *(*entryNoHash[K, V])(ptr)
			}
			more := yield(noEscape(&it))
			switch it.op {
			case updateOp:
				if cacheHash[K]() {
					storePtr(b.At(j), unsafe.Pointer(&entryWithHash[K, V]{
						hash: hash, key: it.entry.key, val: it.entry.val,
					}))
				} else {
					updated := it.entry
					storePtr(b.At(j), unsafe.Pointer(&updated))
				}
			case deleteOp:
				if m.shrinkOn {
					*deletedFrom = table
				}
				storePtr(b.At(j), nil)
				meta = setByte(b.trimSpare(meta), h2Empty, j)
				if b == root {
					root.UnlockWithMeta(meta)
				} else {
					storeUint64(&b.meta, meta)
					if mapPruneOverflowBuckets && meta&metaMask == 0 {
						b.pruneEmpty(prev, meta)
					}
					root.Unlock()
				}
				table.size.Add(0, ^uintptr(0))
				return more
			}
			root.Unlock()
			return more
		}
		if meta&opNextMask == 0 {
			break
		}
	}
	root.Unlock()
	return true
}

// Only shrink the scanned table. tryResize rechecks the table and load
// after taking ownership, without retrying on a replacement table.
//
//go:noinline
func (m *Map[K, V]) shrinkAfterRange(table *mapTable) {
	if loadPtr(&m.rs) != nil || loadPtr(&m.table) != unsafe.Pointer(table) {
		return
	}
	tableLen := table.mask + 1
	if m.minLen < tableLen &&
		int(table.size.Value(0)) < int(tableLen*entriesPerBucket/shrinkFraction) {
		m.tryResize(table, mapShrinkHint, automaticShrinkFit)
	}
}

// Clear compatible with `sync.Map`
func (m *Map[K, V]) Clear() {
	table := (*mapTable)(loadPtr(&m.table))
	if table == nil {
		return
	}
	m.rebuild(mapRebuildBlockWritersHint, func(_ *MapRebuild[K, V]) {
		newTable := newMapTable(m.minLen, maxProcs())
		atomic.StorePointer(&m.table, unsafe.Pointer(newTable))
	})
}

// Grow preallocates space for sizeAdd additional entries based on the
// current live count. It does nothing if sizeAdd is non-positive or the
// table is already large enough.
//
// Call Grow before a batch of inserts. It does not raise the minimum set
// by [WithCapacity]. [Map.Shrink] or [WithAutoShrink] can reclaim
// this space, including during the batch.
func (m *Map[K, V]) Grow(sizeAdd int) {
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
// [Map.Grow] and works whether or not [WithAutoShrink] is enabled.
func (m *Map[K, V]) Shrink() {
	table := (*mapTable)(loadPtr(&m.table))
	if table == nil || table.mask+1 <= m.minLen {
		return
	}
	m.doResize(mapShrinkHint, 0)
}

// resizeLen also runs after taking resize ownership. A concurrent Clear can
// replace the table, and a Rebuild can change the size of the same table.
func (m *Map[K, V]) resizeLen(table *mapTable, hint mapRebuildHint, sizeAdd int) uintptr {
	tableLen := table.mask + 1
	// A striped sum can briefly look negative. Clamp before adding sizeAdd
	// so a Grow request still reserves the full number of additional entries.
	size := max(int(table.size.Value(0)), 0)
	if sizeAdd < 0 {
		if hint == mapGrowHint && size >= table.growCap {
			return tableLen << 1
		}
		if hint == mapShrinkHint && tableLen > m.minLen && size < int(tableLen*entriesPerBucket/shrinkFraction) {
			if sizeAdd == automaticShrinkFit {
				// Target at most half of growCap so bulk deletes drop multiple
				// levels in one rebuild without landing right next to growCap.
				return min(max(calcTableLen(size*2), m.minLen), tableLen>>1)
			}
			return tableLen >> 1
		}
		return tableLen
	}
	target := max(calcTableLen(size+sizeAdd), m.minLen)
	if hint == mapGrowHint {
		return max(target, tableLen)
	}
	return min(target, tableLen)
}

func (m *Map[K, V]) doResize(
	hint mapRebuildHint,
	sizeAdd int,
) {
	for {
		table := (*mapTable)(loadPtr(&m.table))
		if m.resizeLen(table, hint, sizeAdd) == table.mask+1 {
			return
		}
		// Help finishing rebuild if needed
		if rs := (*rebuildState)(loadPtr(&m.rs)); rs != nil {
			switch rs.hint {
			case mapGrowHint, mapShrinkHint:
				if loadPtr(&rs.newTable) != nil {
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
func (m *Map[K, V]) CloneTo(clone *Map[K, V]) {
	clone.Clear()
	table := (*mapTable)(loadPtr(&m.table))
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
	newLen := max(calcTableLen(int(table.size.Value(0))), m.minLen)
	newTable := newMapTable(newLen, maxProcs())
	atomic.StorePointer(&clone.table, unsafe.Pointer(newTable))
	for k, v := range m.All() {
		clone.Store(k, v)
	}
}

// Rebuild performs a map rebuild operation with the given function.
// New public writers wait while the rebuild is active; concurrent readers are
// allowed and can observe intermediate updates. Writers that already passed
// the rebuild check under a bucket lock may finish concurrently.
//
// Parameters:
//   - fn: The function to execute during rebuild.
//     It receives a MapRebuild instance.
//
// Notes:
//   - You must use the `m *MapRebuild[K, V]` parameter passed to `fn` for
//     processing. Do not call methods on the Map instance directly, as this
//     may cause deadlocks.
//   - fn must return normally. An escaping panic leaves the rebuild active;
//     recovery outside Rebuild does not release it or roll back changes.
func (m *Map[K, V]) Rebuild(fn func(m *MapRebuild[K, V])) {
	m.rebuild(mapRebuildBlockWritersHint, fn)
}

// rebuild reorganizes the map. Only these hints are supported:
//   - mapRebuildAllowWritersHint: allows concurrent reads/writes
//   - mapRebuildBlockWritersHint: allows concurrent reads
func (m *Map[K, V]) rebuild(
	hint mapRebuildHint,
	fn func(m *MapRebuild[K, V]),
) {
	for {
		// Help finishing rebuild if needed
		if rs := (*rebuildState)(loadPtr(&m.rs)); rs != nil {
			switch rs.hint {
			case mapGrowHint, mapShrinkHint:
				if loadPtr(&rs.newTable) != nil {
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
			// Initialize while holding rs so callback writes cannot wait on it.
			if loadPtr(&m.table) == nil {
				m.init(&MapConfig{})
			}
			fn(noEscape(&MapRebuild[K, V]{m: m}))
			m.endRebuild(rs)
			return
		}
	}
}

// slowInit may be called concurrently by multiple goroutines, so it requires
// synchronization with a "lock" mechanism.
//
//go:noinline
func (m *Map[K, V]) slowInit() *mapTable {
	rs := m.beginRebuild(mapRebuildBlockWritersHint)
	if rs == nil {
		// Another goroutine is initializing, wait for it to complete
		rs = (*rebuildState)(loadPtr(&m.rs))
		if rs != nil {
			rs.latch.Wait()
		}
		// Now the table should be initialized
		return (*mapTable)(loadPtr(&m.table))
	}

	// Although the table is always changed when rs is not nil,
	// it might have been changed before that.
	table := (*mapTable)(loadPtr(&m.table))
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

func (m *Map[K, V]) beginRebuild(hint mapRebuildHint) *rebuildState {
	if loadPtr(&m.rs) != nil {
		return nil
	}
	rs := &rebuildState{hint: hint}
	if !atomic.CompareAndSwapPointer(&m.rs, nil, unsafe.Pointer(rs)) {
		return nil
	}
	return rs
}

func (m *Map[K, V]) endRebuild(rs *rebuildState) {
	atomic.StorePointer(&m.rs, nil)
	rs.latch.Open()
}

//go:noinline
func (m *Map[K, V]) tryResize(table *mapTable, hint mapRebuildHint, sizeAdd int) bool {
	if (*mapTable)(loadPtr(&m.table)) != table {
		return false
	}
	rs := m.beginRebuild(hint)
	if rs == nil {
		return false
	}

	if (*mapTable)(loadPtr(&m.table)) != table {
		m.endRebuild(rs)
		return false
	}
	tableLen := table.mask + 1
	newLen := m.resizeLen(table, hint, sizeAdd)
	if newLen == tableLen {
		m.endRebuild(rs)
		return true
	}
	if hint == mapGrowHint {
		atomic.AddUint32(&m.growths, 1)
	} else {
		atomic.AddUint32(&m.shrinks, 1)
	}

	cpus := maxProcs()
	rs.chunks, rs.chunkSz = mapResizeChunks(tableLen, newLen, cpus)
	rs.oldTable = unsafe.Pointer(table)
	newTable := newMapTable(newLen, cpus)
	atomic.StorePointer(&rs.newTable, unsafe.Pointer(newTable))
	m.helpCopyAndWait(rs)
	return true
}

//go:noinline
func (m *Map[K, V]) helpCopyAndWait(rs *rebuildState) {
	newTable := (*mapTable)(loadPtr(&rs.newTable))
	newLen := newTable.mask + 1
	oldTable := (*mapTable)(rs.oldTable)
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
			// Copying completed
			atomic.StorePointer(&m.table, unsafe.Pointer(newTable))
			m.endRebuild(rs)
			return
		}
	}
}

func (m *Map[K, V]) copyBucket(
	table *mapTable,
	start, end uintptr,
	oldLen, baseLen uintptr,
	newTable *mapTable,
) {
	// Copiers write destination buckets without locking them. Keep the low
	// bits from i because Go can hash the same NaN differently on each call.
	// Only the routing bits added by a grow may come from the new hash.
	growMask := newTable.mask &^ (baseLen - 1)
	var copied uintptr
	for i := start; i < end; i++ {
		// Visit all source buckets that map to this destination bucket.
		// In Grow, runs once. In Shrink, runs twice (usually).
		for srcIdx := i; srcIdx < oldLen; srcIdx += baseLen {
			srcB := table.buckets.At(srcIdx)
			srcB.Lock()
			b := srcB
			for {
				meta := loadUint64Fast(&b.meta)
				for marked := meta & metaMask; marked != 0; marked &= marked - 1 {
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
							h1v = hash / entriesPerBucket
						}
						idx |= h1v & growMask
					}
					destB := newTable.buckets.At(idx)
					// Append entry to the destination bucket
					for {
						meta := destB.meta
						if empty := (^meta) & metaMask; empty != 0 {
							emptyIdx := firstMarkedByteIndex(empty)
							destB.meta = setByte(meta, h2v, emptyIdx)
							*destB.At(emptyIdx) = ePtr
							break
						}
						if meta&opNextMask == 0 {
							destB.next = unsafe.Pointer(&bucket{
								meta:    setByte(metaEmpty, h2v, 0),
								entries: [entriesPerBucket]unsafe.Pointer{ePtr},
							})
							destB.meta = meta | opNextMask
							break
						}
						destB = (*bucket)(destB.next)
					}
					copied++
				}
				if meta&opNextMask == 0 {
					break
				}
				b = (*bucket)(b.next)
			}
			srcB.Unlock()
		}
	}
	if copied != 0 {
		newTable.size.Add(0, copied)
	}
}

//go:nosplit
func (b *bucket) At(i uintptr) *unsafe.Pointer {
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
func (b *bucket) Lock() {
	// Inline BitLockUint64(&b.meta, opLockMask)
	cur := atomic.LoadUint64(&b.meta)
	if !atomic.CompareAndSwapUint64(&b.meta, cur&^opLockMask, cur|opLockMask) {
		slowBitLockUint64(&b.meta, opLockMask)
	}
}

//go:nosplit
func (b *bucket) Unlock() {
	BitUnlockUint64Fast(&b.meta, opLockMask)
}

//go:nosplit
func (b *bucket) UnlockWithMeta(meta uint64) {
	BitUnlockWithStoreUint64(&b.meta, opLockMask, meta)
}

//go:noinline
func panicMapCompareAndSwapValueNotComparable() {
	panic("called CompareAndSwap when value is not of comparable type")
}

//go:noinline
func panicMapCompareAndDeleteValueNotComparable() {
	panic("called CompareAndDelete when value is not of comparable type")
}
