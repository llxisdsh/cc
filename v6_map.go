//go:build !race

package cc

import (
	"math/bits"
	"math/rand/v2"
	"runtime"
	"sync/atomic"
	"unsafe"
)

// V6 compile-time feature knobs.
const (
	// v6EnableIntKey enables the specialized integer hash/start path.
	v6EnableIntKey = true
	// v6EnableDedupVal skips publishing an update when the new value equals
	// the existing value and a value equality function is available.
	v6EnableDedupVal = true
	// v6EnableStoreInGrow lets a completed insert skip helping an
	// ongoing resize. A writer blocked by a full probe window must help.
	v6EnableStoreInGrow = false
	// v6EnableAggressiveGrow reserves extra space if other writers
	// insert between the occupancy sample and winning the resize.
	v6EnableAggressiveGrow = true
	// v6EnableSameKeyTombstoneReuse lets a Store revive a tombstone left by
	// the same key. When disabled, deletes clear both key and value while the
	// tombstone remains as a probe-continuation marker until resize compaction.
	v6EnableSameKeyTombstoneReuse = true
	// v6EnableTerminalTombstoneReuse lets an insert reuse a deleted lane in the
	// same bucket after an empty lane proves the key absent.
	v6EnableTerminalTombstoneReuse = true
)

// V6 table geometry.
const (
	// Bucket lane count. 3..7 lanes are supported; 6 is the default V6 layout.
	v6SlotsPerBucket = 6
	// Smallest table size; keep it power-of-two for mask-based bucket indexing.
	v6MinBuckets = 32
	// Target occupancy for physical lanes; tombstones count as occupied until
	// resize/compaction.
	v6LoadFactor = 0.75
)

// V6 ctrl word layout derived from v6SlotsPerBucket: low bytes are lane tags,
// followed by writing, frozen, and the remaining high bits as version.
const (
	// Terminal tombstone reuse needs enough lanes for Full + Deleted + Empty in
	// one bucket; the upper bound preserves room for control bits in the 64-bit word.
	_ = uint8(1) / uint8(v6SlotsPerBucket-2) // 3 <= slots
	_ = uint8(1) / uint8(8-v6SlotsPerBucket) // slots <= 7

	v6TagBits        = v6SlotsPerBucket * 8
	v6TagMask        = (uint64(1) << v6TagBits) - 1
	v6TagByteLow     = v6TagMask / 0xff
	v6LaneMarkerMask = v6TagByteLow * 0x80

	v6WritingShift = v6TagBits
	v6FrozenShift  = v6TagBits + 1
	v6VersionShift = v6TagBits + 2
	v6VersionBits  = 64 - v6VersionShift

	// Keep ctrl for version/frozen/writing only. If miss-heavy workloads need a
	// probe-continuation hint, prefer a side structure so displaced inserts do not
	// have to update shared bucket metadata.
	v6WritingMask = uint64(1) << v6WritingShift
	v6FrozenMask  = uint64(1) << v6FrozenShift
	v6VersionMask = ^((uint64(1) << v6VersionShift) - 1)
	v6VersionInc  = uint64(1) << v6VersionShift
)

// Reserved lane-tag states. Full h2 tags always have the high bit set, so they
// cannot collide with Empty or Deleted.
const (
	v6TagEmpty   = uint8(0)
	v6TagDeleted = uint8(1)
)

// V6 table counters. Occupied tracks physical lanes that are no longer Empty
// (Full + Tombstone); Tombstones tracks lanes currently in Deleted state.
const (
	v6CntOccupied   = probeOccupied
	v6CntTombstones = probeTombstones
)

// V6 write/search status codes used by retrying public operations.
type v6Status uint8

const (
	v6OK v6Status = iota
	v6Full
	v6Retry
	v6Frozen
)

// V6Map is an experimental SWAR-probed open-addressed map.
//
// Each bucket stores v6SlotsPerBucket one-byte tags plus a compact control
// word. Entries are kept in a separate flat array and addressed by bucket/lane,
// so probing stays compact while key/value storage remains contiguous. Reads
// use a bucket version snapshot; writes publish through a short per-bucket
// writing window. Resize freezes old buckets before copying them. Like
// [OFHTMap], V6 uses SeqLockSlot to keep key/value reads within the
// version-checked window on weakly ordered architectures.
//
// With [WithAutoShrink], deletions and insertion-triggered tombstone
// compaction may shrink a sparse table.
//
// Integer keys use the fast integer hash path. Other comparable key shapes
// keep Go's built-in hasher to preserve == semantics. Use [WithKeyHasherUnsafe]
// to supply a custom hasher for custom key types.
//
// Notes:
//   - V6 favors compact buckets and read-path speed. With the default six
//     lanes, version-wrap ABA requires an operation to retain a control snapshot
//     across at least 16,384 same-bucket modifications and observe the same
//     tag/control state again.
//   - Write/rebuild callbacks must return normally; see [V6Map.Compute] and [V6Map.Rebuild].
type V6Map[K comparable, V any] struct {
	_         noCopy
	table     atomic.Pointer[v6Table[K, V]]
	rs        atomic.Pointer[v6RebuildState]
	initState atomic.Uint32
	intKey    bool
	canDedup  bool
	shrinkOn  bool
	seed      uintptr
	keyHash   HashFunc
	valEqual  EqualFunc
	minLen    uintptr
}

// v6RebuildState blocks new writers while a Rebuild (or Clear) holds the map.
// Readers never wait on it; cooperative resize is independent of it.
type v6RebuildState struct {
	latch Latch
}

// Writers check nextTable before probing. Keep it and the size counter's
// base and mask in the first eight words, ahead of the copy counters.
type v6Table[K comparable, V any] struct {
	buckets      unsafeSlice[v6Bucket]
	entries      unsafeSlice[SeqLockSlot[v6Entry[K, V]]]
	mask         uintptr
	probeLimit   uintptr
	nextTable    atomic.Pointer[v6Table[K, V]]
	stripeCap    int
	size         PooledLocalCounterN
	growCap      int
	chunkSz      uintptr
	chunks       uint32
	allocating   atomic.Uint32  // 0 idle, 1 resize claimed, 2 waiter seen
	copyIdx      atomic.Uint32  // Next source chunk to claim
	copyDone     atomic.Uint32  // Completed source chunks
	copyMaxProbe atomic.Uintptr // Longest probe while copying into this table
}

// v6Bucket stores the tags and control metadata unified in a single 64-bit word.
// Layout: v6SlotsPerBucket bytes for tags, then writing/frozen/version control
// bits in the remaining high bits. The bucket stays exactly 8 bytes.
//
// ABA boundary: the single atomic state makes tag and control snapshots
// tear-free. The version field is not a formal ABA-proof sequence counter, but
// a harmful version-wrap ABA requires all of these conditions at once:
//  1. writes to the same bucket complete a full version wrap;
//  2. an operation retains the old control snapshot across that wrap; and
//  3. the tags and control bits return to the same state, allowing an entry copy
//     to pass validation against that repeated state.
//
// For small K/V types, the entry copy is usually only a few machine-word loads,
// while a version wrap needs many consecutive modifications to the same bucket.
// A previously recorded public-API stress test using string keys and string
// values ran for 30 minutes without reproducing a failure. The relevant factors
// are K/V copy size, bucket mutation rate, and scheduler, OS, or callback pauses
// that extend the snapshot's lifetime. V6 intentionally favors compact buckets
// and read-path speed over formal ABA immunity for arbitrary K/V sizes. With
// the default 6 lanes, v6VersionBits is 14 and the wrap distance is 16,384 writes.
//
// Notes:
//   - A controlled public-API test paused Swap in WithValueEqual after reading
//     the entry, performed 16,384 same-key updates, then resumed it. Swap stored
//     its new value but returned the pre-pause value. With 16,383 or 16,385 updates,
//     it retried and returned the latest value. This demonstrates a stale previous
//     value without requiring a torn K/V copy. The stress run and the forced
//     schedule cover different interleavings; neither establishes their frequency
//     in normal workloads.
//
// Default 6-lane ctrl layout:
//
// ┌───────────────────┬──────┬───────┬─────────────────────────────────────┐
// │ version (14 bits) │frozen│writing│     6 × 8-bit h2 tags (48 bits)     │
// │    bits 63-50     │bit 49│bit 48 │              bits 47-0              │
// └───────────────────┴──────┴───────┴─────────────────────────────────────┘
//
// The actual shifts are derived from v6SlotsPerBucket:
// tags occupy bits [0, v6TagBits), followed by writing, frozen, then version.
type v6Bucket struct {
	state atomic.Uint64
}

// v6Entry intentionally does not cache the full hash.
//
// An entryWithHash-style layout was tested for string keys. It did not produce
// a stable insert-throughput win in V6: bucket tags already filter most failed
// candidates before key equality, and adding a hash widens every flat entry,
// increasing cache footprint and resize copy traffic. Keep the hash out of the
// V6 payload unless a future benchmark demonstrates a clear net win for a
// specific larger-key workload.
type v6Entry[K comparable, V any] struct {
	key K
	val V
}

// NewV6Map creates a new V6Map instance. Direct zero-value initialization is
// also supported.
func NewV6Map[K comparable, V any](options ...func(*MapConfig)) *V6Map[K, V] {
	var cfg MapConfig
	for _, o := range options {
		o(noEscape(&cfg))
	}
	m := &V6Map[K, V]{}
	m.init(noEscape(&cfg))
	return m
}

func (m *V6Map[K, V]) init(cfg *MapConfig) {
	if cfg.keyHash == nil {
		cfg.keyHash = parseKeyInterface[K]()
	}
	if cfg.valEqual == nil {
		cfg.valEqual = parseValueInterface[V]()
	}
	m.keyHash, m.valEqual, m.intKey = defaultHasher[K, V]()
	m.intKey = v6EnableIntKey && m.intKey
	if cfg.keyHash != nil {
		m.keyHash = cfg.keyHash
		m.intKey = false
	}
	if cfg.valEqual != nil {
		m.valEqual = cfg.valEqual
	}
	m.canDedup = canDedupValue[V](m.valEqual, cfg.valEqual)
	m.shrinkOn = cfg.autoShrink
	m.seed = uintptr(rand.Uint64())
	m.minLen = v6CalcBucketLen(cfg.capacity)
	m.table.Store(newV6Table[K, V](m.minLen))
}

// Load returns the value stored for key, if any.
func (m *V6Map[K, V]) Load(key K) (value V, ok bool) {
	table := m.table.Load()
	if table == nil {
		return *new(V), false
	}
	var hash uintptr
	if m.intKey {
		hash = intHash[K](noescape(unsafe.Pointer(&key)))
	} else {
		hash = m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
	}
	tag, start := v6HashParts(hash, m.intKey, table.mask)
	for probe := uintptr(0); probe < table.probeLimit; probe++ {
		bi := (start + probe) & table.mask
		b := table.buckets.At(bi)
		// spins := 0
	retryBucket:
		ctrl := b.state.Load()
		if ctrl&v6WritingMask != 0 {
			// delay(&spins)
			goto retryBucket
		}
		match := v6MatchBits(ctrl, tag)
		for match != 0 {
			lane := v6FirstMarkedLane(match)
			e := table.entry(bi, lane).ReadUnfenced()
			ctrl2 := b.state.Load()
			if ctrl != ctrl2 {
				goto retryBucket
			}
			if e.key == key {
				return e.val, true
			}
			match &= match - 1
		}
		if v6EmptyBits(ctrl) != 0 {
			if ctrl != b.state.Load() {
				goto retryBucket
			}
			return *new(V), false
		}
	}
	return *new(V), false
}

// Store inserts or replaces the value for key.
func (m *V6Map[K, V]) Store(key K, value V) {
	m.store(&key, &value, false)
}

// LoadOrStore returns the existing value for the key if present.
// Otherwise, it stores and returns the given value.
// The loaded result is true if the value was loaded, false if stored.
func (m *V6Map[K, V]) LoadOrStore(key K, value V) (actual V, loaded bool) {
	return m.store(&key, &value, true)
}

// LoadOrStoreFn loads the value for a key if present.
// Otherwise, it stores and returns the value returned by valueFn.
// The loaded result is true if the value was loaded, false if stored.
// valueFn is only invoked when the key is absent.
func (m *V6Map[K, V]) LoadOrStoreFn(
	key K,
	valueFn func() V,
) (actual V, loaded bool) {
	fn := func(e *MapEntry[K, V]) {
		if e.Loaded() {
			return
		}
		e.Update(valueFn())
	}
	return m.computeEntry(&key, fn, computeInit|computeSkipIfFound)
}

// Swap stores value for key and returns the previous value if any.
// The loaded result reports whether the key was present.
func (m *V6Map[K, V]) Swap(key K, value V) (previous V, loaded bool) {
	actual, loaded := m.store(&key, &value, false)
	if !loaded {
		return *new(V), false
	}
	return actual, true
}

// LoadAndUpdate replaces the value for an existing key and returns the previous
// value. It leaves the map unchanged when key is absent.
func (m *V6Map[K, V]) LoadAndUpdate(key K, value V) (previous V, loaded bool) {
	return m.update(&key, &value, false)
}

// LoadAndDelete deletes the value for key and returns the previous value, if
// present.
func (m *V6Map[K, V]) LoadAndDelete(key K) (previous V, loaded bool) {
	return m.delete(&key, true)
}

// Delete removes the value for key, if any.
func (m *V6Map[K, V]) Delete(key K) {
	m.delete(&key, false)
}

// CompareAndSwap replaces the value for key only when the current value equals
// old. It returns whether the replacement happened.
func (m *V6Map[K, V]) CompareAndSwap(key K, old V, new V) (swapped bool) {
	if m.table.Load() == nil {
		return false
	}
	if !m.canDedup {
		if m.valEqual == nil {
			panicV6ValueNotComparable()
		}
		// Validate old before acquiring the bucket write window so an
		// uncomparable dynamic interface value panics without leaving it locked.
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

// CompareAndDelete deletes key only when the current value equals old. It
// returns whether the deletion happened.
func (m *V6Map[K, V]) CompareAndDelete(key K, old V) (deleted bool) {
	if m.table.Load() == nil {
		return false
	}
	if !m.canDedup {
		if m.valEqual == nil {
			panicV6ValueNotComparable()
		}
		// Validate old before acquiring the bucket write window so an
		// uncomparable dynamic interface value panics without leaving it locked.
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
// Callback signature:
//
//		fn(e *MapEntry[K, V])
//
//	  - Use e.Loaded() and e.Value() to inspect the current state
//	  - Use e.Update(newV) to upsert; Use e.Delete() to remove
//
// The callback runs inside the bucket's short write window; keep it
// lightweight and do not call other operations on the same map from it.
//
// Notes:
//   - Ending the write window is not deferred for performance. fn must return
//     normally; recover inside fn if needed, not around Compute. Recovery does not
//     roll back entry changes. An escaping panic leaves the bucket write-locked.
//
// Returns:
//   - actual: the current value in the map after the operation
//   - loaded: true if the key existed before the operation
func (m *V6Map[K, V]) Compute(key K, fn func(e *MapEntry[K, V])) (actual V, loaded bool) {
	return m.computeEntry(&key, fn, computeInit)
}

func (m *V6Map[K, V]) computeEntry(
	key *K,
	fn func(*MapEntry[K, V]),
	flags computeFlags,
) (actual V, loaded bool) {
	table := m.table.Load()
	if table == nil {
		if flags&computeInit == 0 {
			return *new(V), false
		}
		table = m.slowInit()
	}
	var hash uintptr
	if m.intKey {
		hash = intHash[K](noescape(unsafe.Pointer(key)))
	} else {
		hash = m.keyHash(noescape(unsafe.Pointer(key)), m.seed)
	}
	for {
		if flags&computeIgnoreHint == 0 {
			if rs := m.rs.Load(); rs != nil {
				rs.latch.Wait()
				table = m.table.Load()
				continue
			}
		}
		if next := table.nextTable.Load(); next != nil {
			table = m.helpResizeInto(table, next)
			continue
		}
		status, actual, loaded, shouldCheckResize := m.computeIn(table, key, hash, fn, flags)
		switch status {
		case v6OK:
			if shouldCheckResize {
				m.resizeIfNeeded(table)
			}
			return actual, loaded
		case v6Full:
			if flags&computeSkipIfNotFound != 0 {
				return *new(V), false
			}
			table = m.tryResize(table, probeLimitReached)
		case v6Frozen:
			table = m.helpResize(table)
		}
	}
}

// Range calls yield sequentially for each key and value present in the map
// until yield returns false or the traversal finishes.
//
// Range is weakly consistent: concurrent updates may or may not be observed,
// and entries may be skipped or observed more than once if a resize restarts
// placement while the traversal is in progress.
func (m *V6Map[K, V]) Range(yield func(K, V) bool) {
	table := m.table.Load()
	if table == nil {
		return
	}

	var cache [v6SlotsPerBucket]v6Entry[K, V]
	unsafeCache := toUnsafeSlice(&cache[0])
	for i := uintptr(0); i <= table.mask; i++ {
		b := table.buckets.At(i)
	retry:
		ctrl := b.state.Load()
		if ctrl&v6WritingMask != 0 {
			goto retry
		}
		full := v6FullBits(ctrl)
		var cacheCount uintptr
		for full != 0 {
			lane := v6FirstMarkedLane(full)
			*unsafeCache.At(cacheCount) = table.entry(i, lane).ReadUnfenced()
			cacheCount++
			full &= full - 1
		}
		ctrl2 := b.state.Load()
		if ctrl != ctrl2 {
			goto retry
		}
		for j := range cacheCount {
			kv := unsafeCache.At(j)
			if !yield(kv.key, kv.val) {
				return
			}
		}
	}
}

// All returns Range as a range-over-func iterator.
func (m *V6Map[K, V]) All() func(yield func(K, V) bool) {
	return m.Range
}

// ToMap collects up to limit entries into a map[K]V.
// Omitting limit collects everything; limit <= 0 returns an empty map.
func (m *V6Map[K, V]) ToMap(limit ...int) map[K]V {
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
func (m *V6Map[K, V]) Entries() func(yield func(e *MapEntry[K, V]) bool) {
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
//   - The callback runs inside the bucket's write window: concurrent readers
//     and writers of that bucket spin until the window closes. Keep yield
//     short and return normally to close the window. Do not call back into
//     the same map from yield.
//   - After a resize, compaction or [V6Map.Rebuild], continues from the first
//     unvisited bucket. A table change does not replay earlier callbacks.
//   - Provides weakly consistent iteration: entries may be updated, added,
//     or removed concurrently, and may or may not be observed. A NaN key or
//     a key containing NaN moved by a concurrent resize may be skipped.
//   - With [WithAutoShrink], deletions on the current table may trigger one
//     shrink after the scan. [MapRebuild.ComputeRange] skips this step.
func (m *V6Map[K, V]) ComputeRange(yield func(e *MapEntry[K, V]) bool) {
	m.computeRange(yield, false)
}

func (m *V6Map[K, V]) computeRange(yield func(e *MapEntry[K, V]) bool, ignoreRebuildState bool) {
	table := m.table.Load()
	if table == nil {
		return
	}
	var start uintptr
	deleted := false
	for {
		next, rs, didDelete := m.computeRangeFrom(table, start, yield, ignoreRebuildState)
		deleted = deleted || didDelete
		if rs != nil {
			rs.latch.Wait()
			start = next
			continue
		}
		if next <= table.mask {
			// A frozen bucket on the current table still needs help copying.
			m.computeRangeRemaining(table, next, yield, ignoreRebuildState, m.table.Load() == table)
		} else if deleted && m.shrinkOn && !ignoreRebuildState {
			m.shrinkIfNeeded(table)
		}
		return
	}
}

// Return the first unvisited bucket, or the table length on completion
// (including early stop). Only a blocking Rebuild resumes this scan.
func (m *V6Map[K, V]) computeRangeFrom(
	table *v6Table[K, V],
	start uintptr,
	yield func(e *MapEntry[K, V]) bool,
	ignoreRebuildState bool,
) (uintptr, *v6RebuildState, bool) {
	it := MapEntry[K, V]{
		loaded: true,
	}
	deleted := false
	for i := start; i <= table.mask; i++ {
		if !ignoreRebuildState {
			if rs := m.rs.Load(); rs != nil {
				return i, rs, deleted
			}
			if m.table.Load() != table {
				return i, nil, deleted
			}
		}
		b := table.buckets.At(i)
	retryBucket:
		ctrl := b.state.Load()
		// Even an empty bucket may have a writer publishing its first
		// entry. A frozen bucket needs help copying to the new table.
		if ctrl&(v6LaneMarkerMask|v6WritingMask|v6FrozenMask) == 0 {
			continue
		}
		ctrl, status := v6BeginWriteWithCtrl(b, ctrl)
		if status != v6OK {
			if status == v6Retry {
				goto retryBucket
			}
			return i, nil, deleted
		}
		newCtrl := ctrl
		tombstoneAdds := uintptr(0)
		modified := false
		stop := false
		for full := v6FullBits(ctrl); full != 0; full &= full - 1 {
			lane := v6FirstMarkedLane(full)
			slot := table.entry(i, lane)
			e := slot.ReadUnfenced()
			it.entry.key, it.entry.val = e.key, e.val
			it.op = cancelOp
			shouldContinue := yield(noEscape(&it))
			switch it.op {
			case updateOp:
				slot.WriteUnfenced(v6Entry[K, V]{key: e.key, val: it.entry.val})
				modified = true
			case deleteOp:
				if v6EnableSameKeyTombstoneReuse {
					slot.WriteUnfenced(v6Entry[K, V]{key: e.key})
				} else {
					slot.WriteUnfenced(v6Entry[K, V]{})
				}
				newCtrl = v6SetTag(newCtrl, lane, v6TagDeleted)
				tombstoneAdds++
				modified = true
			default:
				// cancelOp: no-op
			}
			if !shouldContinue {
				stop = true
				break
			}
		}
		if modified {
			v6EndWriteModified(b, newCtrl)
		} else {
			v6EndWriteUnchanged(b, newCtrl)
		}
		if tombstoneAdds != 0 {
			table.size.Add(v6CntTombstones, tombstoneAdds)
			deleted = true
		}
		if stop {
			break
		}
	}
	return table.bucketLen(), nil, deleted
}

// computeRangeRemaining walks the frozen remaining buckets of the retired
// table, then applies yield through the current table.
// Only deletions made on the replacement table can trigger a shrink at the end.
//
//go:noinline
func (m *V6Map[K, V]) computeRangeRemaining(
	old *v6Table[K, V],
	start uintptr,
	yield func(e *MapEntry[K, V]) bool,
	ignoreRebuildState bool,
	helpFirst bool,
) {
	if helpFirst {
		m.helpResize(old)
	}
	if old.nextTable.Load() == nil {
		return // Clear or an empty replacement.
	}
	flags := computeSkipIfNotFound | computeSkipShrink
	if ignoreRebuildState {
		flags |= computeIgnoreHint
	}
	var table *v6Table[K, V]
	deleted := false
	shouldContinue := true
	fn := func(e *MapEntry[K, V]) {
		if !e.Loaded() {
			return
		}
		shouldContinue = yield(noEscape(e))
		if e.op == deleteOp {
			deleted = true
		}
	}

	for i := start; i <= old.mask; i++ {
		ctrl := old.buckets.At(i).state.Load()
		if ctrl&v6FrozenMask == 0 {
			return // Clear discarded a resize before it finished.
		}
		for full := v6FullBits(ctrl); full != 0; full &= full - 1 {
			lane := v6FirstMarkedLane(full)
			key := old.entry(i, lane).ReadUnfenced().key
			// A key unequal to itself (e.g. NaN) cannot match a lookup in the new table.
			if key != key {
				continue
			}
			// Clear can replace the table during yield. Only shrink if the
			// table observed before lookup is still current at the end.
			if m.shrinkOn {
				if cur := m.table.Load(); cur != table {
					table, deleted = cur, false
				}
			}
			m.computeEntry(noEscape(&key), fn, flags)
			if !shouldContinue {
				goto done
			}
		}
	}
done:
	if deleted && table != nil && !ignoreRebuildState {
		m.shrinkIfNeeded(table)
	}
}

type v6MapStats struct {
	Buckets        uintptr
	Capacity       uintptr
	Live           uintptr
	Occupied       uintptr
	Tombstones     uintptr
	FullBuckets    uintptr
	FullLanes      uintptr
	EmptyLanes     uintptr
	TombstoneLanes uintptr
	MaxProbe       uintptr
	ProbeTotal     uintptr
	ProbeSamples   uintptr
}

func (m *V6Map[K, V]) stats() v6MapStats {
	table := m.table.Load()
	var occupied, tombstones uintptr
	if table != nil {
		occupied = table.size.Value(v6CntOccupied)
		tombstones = table.size.Value(v6CntTombstones)
	}
	stats := v6MapStats{
		Live:       occupied - tombstones,
		Occupied:   occupied,
		Tombstones: tombstones,
	}
	if table == nil {
		return stats
	}
	stats.Buckets = table.bucketLen()
	stats.Capacity = stats.Buckets * v6SlotsPerBucket
	for i := uintptr(0); i <= table.mask; i++ {
		b := table.buckets.At(i)
		ctrl := b.state.Load()
		full := v6FullBits(ctrl)
		empty := v6EmptyBits(ctrl)
		tombstones := v6DeletedBits(ctrl)
		fullCount := uintptr(bits.OnesCount64(full))
		stats.FullLanes += fullCount
		stats.EmptyLanes += uintptr(bits.OnesCount64(empty))
		stats.TombstoneLanes += uintptr(bits.OnesCount64(tombstones))
		if fullCount == v6SlotsPerBucket {
			stats.FullBuckets++
		}
		fullScan := full
		for fullScan != 0 {
			lane := v6FirstMarkedLane(fullScan)
			e := table.entry(i, lane).ReadUnfenced()
			var hash uintptr
			if m.intKey {
				hash = intHash[K](noescape(unsafe.Pointer(&e.key)))
			} else {
				hash = m.keyHash(noescape(unsafe.Pointer(&e.key)), m.seed)
			}
			_, start := v6HashParts(hash, m.intKey, table.mask)
			probe := (i - start) & table.mask
			stats.ProbeTotal += probe
			stats.ProbeSamples++
			if probe > stats.MaxProbe {
				stats.MaxProbe = probe
			}
			fullScan &= fullScan - 1
		}
	}
	return stats
}

// Size returns occupied slots minus tombstones, summed across stripes.
// Concurrent writers can change either count between reads.
func (m *V6Map[K, V]) Size() int {
	table := m.table.Load()
	if table == nil {
		return 0
	}
	occupied := int(table.size.Value(v6CntOccupied))
	tombstones := int(table.size.Value(v6CntTombstones))
	return max(occupied-tombstones, 0)
}

// Clear clears all key-value pairs from the map.
// New writers wait while the table is replaced. Writers that already entered
// before the rebuild state was installed may finish on their captured table.
func (m *V6Map[K, V]) Clear() {
	if m.table.Load() == nil {
		return
	}
	for {
		if rs := m.rs.Load(); rs != nil {
			rs.latch.Wait()
			continue
		}
		rs := m.beginRebuild()
		if rs == nil {
			continue
		}
		m.drainResize()
		m.table.Store(newV6Table[K, V](m.minLen))
		m.endRebuild(rs)
		return
	}
}

// Rebuild performs a map rebuild operation with the given function.
// New public writers wait while the rebuild state is active; concurrent readers
// are allowed. Writers that already entered before the state was installed may
// finish on their captured table.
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
func (m *V6Map[K, V]) Rebuild(fn func(m *MapRebuild[K, V])) {
	for {
		if rs := m.rs.Load(); rs != nil {
			rs.latch.Wait()
			continue
		}
		rs := m.beginRebuild()
		if rs == nil {
			continue
		}
		m.drainResize()
		fn(noEscape(&MapRebuild[K, V]{f: m}))
		m.endRebuild(rs)
		return
	}
}

func (m *V6Map[K, V]) beginRebuild() *v6RebuildState {
	if m.rs.Load() != nil {
		return nil
	}
	rs := &v6RebuildState{}
	if !m.rs.CompareAndSwap(nil, rs) {
		return nil
	}
	return rs
}

func (m *V6Map[K, V]) endRebuild(rs *v6RebuildState) {
	m.rs.Store(nil)
	rs.latch.Open()
}

// drainResize completes any in-flight cooperative resize so the rebuild
// holder starts from a stable table. Must be called after beginRebuild.
// It must not wait on m.rs (self-deadlock).
func (m *V6Map[K, V]) drainResize() {
	for {
		table := m.table.Load()
		if table == nil {
			return
		}
		if next := table.nextTable.Load(); next != nil {
			m.helpResizeInto(table, next)
			continue
		}
		if table.allocating.Load() == 0 {
			return
		}
		runtime.Gosched()
	}
}

func (m *V6Map[K, V]) store(key *K, val *V, onlyIfAbsent bool) (actual V, loaded bool) {
	table := m.table.Load()
	if table == nil {
		table = m.slowInit()
	}
	var hash uintptr
	if m.intKey {
		hash = intHash[K](noescape(unsafe.Pointer(key)))
	} else {
		hash = m.keyHash(noescape(unsafe.Pointer(key)), m.seed)
	}
	for {
		if rs := m.rs.Load(); rs != nil {
			rs.latch.Wait()
			table = m.table.Load()
			continue
		}
		if next := table.nextTable.Load(); next != nil {
			table = m.helpResizeInto(table, next)
			continue
		}
		status, actual, loaded, shouldCheckResize := m.storeIn(table, key, val, hash, onlyIfAbsent)
		switch status {
		case v6OK:
			if shouldCheckResize {
				m.resizeIfNeeded(table)
			}
			return actual, loaded
		case v6Full:
			table = m.tryResize(table, probeLimitReached)
		case v6Frozen:
			table = m.helpResize(table)
		}
	}
}

func (m *V6Map[K, V]) update(key *K, val *V, onlyIfAbsent bool) (previous V, loaded bool) {
	table := m.table.Load()
	if table == nil {
		return *new(V), false
	}
	var hash uintptr
	if m.intKey {
		hash = intHash[K](noescape(unsafe.Pointer(key)))
	} else {
		hash = m.keyHash(noescape(unsafe.Pointer(key)), m.seed)
	}
	for {
		if rs := m.rs.Load(); rs != nil {
			rs.latch.Wait()
			table = m.table.Load()
			if table == nil {
				return *new(V), false
			}
			continue
		}
		if next := table.nextTable.Load(); next != nil {
			table = m.helpResizeInto(table, next)
			if table == nil {
				return *new(V), false
			}
			continue
		}
		status, previous, loaded := m.updateIn(table, key, val, hash, onlyIfAbsent)
		switch status {
		case v6OK:
			return previous, loaded
		case v6Full:
			return *new(V), false
		case v6Frozen:
			table = m.helpResize(table)
		}
	}
}

func (m *V6Map[K, V]) storeIn(
	table *v6Table[K, V],
	key *K,
	val *V,
	hash uintptr,
	onlyIfAbsent bool,
) (v6Status, V, bool, bool) {
	tag, start := v6HashParts(hash, m.intKey, table.mask)
	for probe := uintptr(0); probe < table.probeLimit; probe++ {
		bi := (start + probe) & table.mask
		b := table.buckets.At(bi)
	retryBucket:
		ctrl := b.state.Load()
		if ctrl&v6FrozenMask != 0 {
			return v6Frozen, *new(V), false, false
		}
		if ctrl&v6WritingMask != 0 {
			goto retryBucket
		}
		match := v6MatchBits(ctrl, tag)
		for match != 0 {
			lane := v6FirstMarkedLane(match)
			slot := table.entry(bi, lane)
			e := slot.ReadUnfenced()
			if ctrl != b.state.Load() {
				goto retryBucket
			}
			if e.key == *key {
				if onlyIfAbsent {
					return v6OK, e.val, true, false
				}
				if v6EnableDedupVal && m.canDedup &&
					m.valEqual(noescape(unsafe.Pointer(&e.val)), noescape(unsafe.Pointer(val))) {
					return v6OK, e.val, true, false
				}
				ctrl, status := v6BeginWriteWithCtrl(b, ctrl)
				if status != v6OK {
					if status == v6Retry {
						goto retryBucket
					}
					return status, *new(V), false, false
				}
				slot.WriteUnfenced(v6Entry[K, V]{key: e.key, val: *val})
				v6EndWriteModified(b, ctrl)
				// The CAS in v6BeginWriteWithCtrl matched the same ctrl snapshot
				// used for the entry read, subject to the version window above.
				return v6OK, e.val, true, false
			}
			match &= match - 1
		}
		if empty := v6EmptyBits(ctrl); empty != 0 {
			if ctrl != b.state.Load() {
				goto retryBucket
			}
			ctrl, status := v6BeginWriteWithCtrl(b, ctrl)
			if status != v6OK {
				if status == v6Retry {
					goto retryBucket
				}
				return status, *new(V), false, false
			}
			lane, reuseDeleted := v6InsertLane(ctrl, empty)
			table.entry(bi, lane).WriteUnfenced(v6Entry[K, V]{key: *key, val: *val})
			ctrl = v6SetTag(ctrl, lane, tag)
			v6EndWriteModified(b, ctrl)
			if reuseDeleted {
				table.size.Add(v6CntTombstones, ^uintptr(0))
				return v6OK, *val, false, false
			}
			local := table.size.Add(v6CntOccupied, 1)
			return v6OK, *val, false, empty&(empty-1) == 0 && int(local) >= table.stripeCap
		}
		if v6EnableSameKeyTombstoneReuse {
			tombstones := v6DeletedBits(ctrl)
			for tombstones != 0 {
				lane := v6FirstMarkedLane(tombstones)
				slot := table.entry(bi, lane)
				e := slot.ReadUnfenced()
				if ctrl != b.state.Load() {
					goto retryBucket
				}
				if e.key == *key {
					ctrl, status := v6BeginWriteWithCtrl(b, ctrl)
					if status != v6OK {
						if status == v6Retry {
							goto retryBucket
						}
						return status, *new(V), false, false
					}
					// Reinsertion owns the new key representation, even for +/-0.
					slot.WriteUnfenced(v6Entry[K, V]{key: *key, val: *val})
					ctrl = v6SetTag(ctrl, lane, tag)
					v6EndWriteModified(b, ctrl)
					table.size.Add(v6CntTombstones, ^uintptr(0))
					return v6OK, *val, false, false
				}
				tombstones &= tombstones - 1
			}
		}
		if ctrl != b.state.Load() {
			goto retryBucket
		}
	}
	return v6Full, *new(V), false, false
}

func (m *V6Map[K, V]) updateIn(
	table *v6Table[K, V],
	key *K,
	val *V,
	hash uintptr,
	onlyIfAbsent bool,
) (v6Status, V, bool) {
	tag, start := v6HashParts(hash, m.intKey, table.mask)
	for probe := uintptr(0); probe < table.probeLimit; probe++ {
		bi := (start + probe) & table.mask
		b := table.buckets.At(bi)
	retryBucket:
		ctrl := b.state.Load()
		if ctrl&v6FrozenMask != 0 {
			return v6Frozen, *new(V), false
		}
		if ctrl&v6WritingMask != 0 {
			goto retryBucket
		}
		match := v6MatchBits(ctrl, tag)
		for match != 0 {
			lane := v6FirstMarkedLane(match)
			slot := table.entry(bi, lane)
			e := slot.ReadUnfenced()
			if ctrl != b.state.Load() {
				goto retryBucket
			}
			if e.key == *key {
				if onlyIfAbsent {
					return v6OK, e.val, true
				}
				if v6EnableDedupVal && m.canDedup &&
					m.valEqual(noescape(unsafe.Pointer(&e.val)), noescape(unsafe.Pointer(val))) {
					return v6OK, e.val, true
				}
				ctrl, status := v6BeginWriteWithCtrl(b, ctrl)
				if status != v6OK {
					if status == v6Retry {
						goto retryBucket
					}
					return status, *new(V), false
				}
				slot.WriteUnfenced(v6Entry[K, V]{key: e.key, val: *val})
				v6EndWriteModified(b, ctrl)
				return v6OK, e.val, true
			}
			match &= match - 1
		}
		if v6EmptyBits(ctrl) != 0 {
			if ctrl != b.state.Load() {
				goto retryBucket
			}
			return v6OK, *new(V), false
		}
		if ctrl != b.state.Load() {
			goto retryBucket
		}
	}
	return v6OK, *new(V), false
}

func (m *V6Map[K, V]) delete(key *K, needValue bool) (previous V, loaded bool) {
	table := m.table.Load()
	if table == nil {
		return *new(V), false
	}
	var hash uintptr
	if m.intKey {
		hash = intHash[K](noescape(unsafe.Pointer(key)))
	} else {
		hash = m.keyHash(noescape(unsafe.Pointer(key)), m.seed)
	}
	for {
		if rs := m.rs.Load(); rs != nil {
			rs.latch.Wait()
			table = m.table.Load()
			if table == nil {
				return *new(V), false
			}
			continue
		}
		if next := table.nextTable.Load(); next != nil {
			table = m.helpResizeInto(table, next)
			if table == nil {
				return *new(V), false
			}
			continue
		}
		status, previous, loaded := m.deleteIn(table, key, hash, needValue)
		switch status {
		case v6OK:
			return previous, loaded
		case v6Full:
			return *new(V), false
		case v6Frozen:
			table = m.helpResize(table)
		}
	}
}

func (m *V6Map[K, V]) deleteIn(
	table *v6Table[K, V],
	key *K,
	hash uintptr,
	needValue bool,
) (v6Status, V, bool) {
	tag, start := v6HashParts(hash, m.intKey, table.mask)
	for probe := uintptr(0); probe < table.probeLimit; probe++ {
		bi := (start + probe) & table.mask
		b := table.buckets.At(bi)

	retryBucket:
		ctrl := b.state.Load()
		if ctrl&v6FrozenMask != 0 {
			return v6Frozen, *new(V), false
		}
		if ctrl&v6WritingMask != 0 {
			goto retryBucket
		}
		match := v6MatchBits(ctrl, tag)
		for match != 0 {
			lane := v6FirstMarkedLane(match)
			slot := table.entry(bi, lane)
			e := slot.ReadUnfenced()
			if ctrl != b.state.Load() {
				goto retryBucket
			}
			if e.key == *key {
				ctrl, status := v6BeginWriteWithCtrl(b, ctrl)
				if status != v6OK {
					if status == v6Retry {
						goto retryBucket
					}
					return status, *new(V), false
				}
				var prev V
				if needValue {
					prev = e.val
				}
				if v6EnableSameKeyTombstoneReuse {
					slot.WriteUnfenced(v6Entry[K, V]{key: e.key})
				} else {
					slot.WriteUnfenced(v6Entry[K, V]{})
				}
				ctrl = v6SetTag(ctrl, lane, v6TagDeleted)
				v6EndWriteModified(b, ctrl)
				local := table.size.Add(v6CntTombstones, 1)
				if m.shrinkOn && table.mask >= m.minLen && probeShrinkSample(local, &table.size) {
					m.shrinkIfNeeded(table)
				}
				return v6OK, prev, true
			}
			match &= match - 1
		}
		if v6EmptyBits(ctrl) != 0 {
			if ctrl != b.state.Load() {
				goto retryBucket
			}
			return v6OK, *new(V), false
		}
		if ctrl != b.state.Load() {
			goto retryBucket
		}
	}
	return v6Full, *new(V), false
}

func (m *V6Map[K, V]) computeIn(
	table *v6Table[K, V],
	key *K,
	hash uintptr,
	fn func(e *MapEntry[K, V]),
	flags computeFlags,
) (v6Status, V, bool, bool) {
	tag, start := v6HashParts(hash, m.intKey, table.mask)
	for probe := uintptr(0); probe < table.probeLimit; probe++ {
		bi := (start + probe) & table.mask
		b := table.buckets.At(bi)
	retryBucket:
		ctrl := b.state.Load()
		if ctrl&v6FrozenMask != 0 {
			return v6Frozen, *new(V), false, false
		}
		if ctrl&v6WritingMask != 0 {
			goto retryBucket
		}
		match := v6MatchBits(ctrl, tag)
		for match != 0 {
			lane := v6FirstMarkedLane(match)
			slot := table.entry(bi, lane)
			e := slot.ReadUnfenced()
			if ctrl != b.state.Load() {
				goto retryBucket
			}
			if e.key == *key {
				if flags&computeSkipIfFound != 0 {
					return v6OK, e.val, true, false
				}
				ctrl, status := v6BeginWriteWithCtrl(b, ctrl)
				if status != v6OK {
					if status == v6Retry {
						goto retryBucket
					}
					return status, *new(V), false, false
				}
				it := MapEntry[K, V]{
					entry:  entryNoHash[K, V](e),
					loaded: true,
				}
				fn(noEscape(&it))
				ret := it.entry.val
				switch it.op {
				case updateOp:
					slot.WriteUnfenced(v6Entry[K, V]{key: e.key, val: it.entry.val})
					v6EndWriteModified(b, ctrl)
					return v6OK, ret, true, false
				case deleteOp:
					if v6EnableSameKeyTombstoneReuse {
						slot.WriteUnfenced(v6Entry[K, V]{key: e.key})
					} else {
						slot.WriteUnfenced(v6Entry[K, V]{})
					}
					ctrl = v6SetTag(ctrl, lane, v6TagDeleted)
					v6EndWriteModified(b, ctrl)
					local := table.size.Add(v6CntTombstones, 1)
					if m.shrinkOn && flags&computeSkipShrink == 0 && table.mask >= m.minLen && probeShrinkSample(local, &table.size) {
						m.shrinkIfNeeded(table)
					}
					return v6OK, ret, true, false
				default:
					v6EndWriteUnchanged(b, ctrl)
					return v6OK, ret, true, false
				}
			}
			match &= match - 1
		}
		if empty := v6EmptyBits(ctrl); empty != 0 {
			if ctrl != b.state.Load() {
				goto retryBucket
			}
			if flags&computeSkipIfNotFound != 0 {
				return v6OK, *new(V), false, false
			}
			ctrl, status := v6BeginWriteWithCtrl(b, ctrl)
			if status != v6OK {
				if status == v6Retry {
					goto retryBucket
				}
				return status, *new(V), false, false
			}
			lane, reuseDeleted := v6InsertLane(ctrl, empty)
			it := MapEntry[K, V]{
				entry: entryNoHash[K, V]{key: *key},
			}
			fn(noEscape(&it))
			if it.op != updateOp {
				v6EndWriteUnchanged(b, ctrl)
				return v6OK, *new(V), false, false
			}
			table.entry(bi, lane).WriteUnfenced(v6Entry[K, V]{key: *key, val: it.entry.val})
			ctrl = v6SetTag(ctrl, lane, tag)
			v6EndWriteModified(b, ctrl)
			if reuseDeleted {
				table.size.Add(v6CntTombstones, ^uintptr(0))
				return v6OK, it.entry.val, false, false
			}
			local := table.size.Add(v6CntOccupied, 1)
			return v6OK, it.entry.val, false, empty&(empty-1) == 0 && int(local) >= table.stripeCap
		}
		if v6EnableSameKeyTombstoneReuse {
			tombstones := v6DeletedBits(ctrl)
			for tombstones != 0 {
				lane := v6FirstMarkedLane(tombstones)
				slot := table.entry(bi, lane)
				e := slot.ReadUnfenced()
				if ctrl != b.state.Load() {
					goto retryBucket
				}
				if e.key == *key {
					if flags&computeSkipIfNotFound != 0 {
						return v6OK, *new(V), false, false
					}
					ctrl, status := v6BeginWriteWithCtrl(b, ctrl)
					if status != v6OK {
						if status == v6Retry {
							goto retryBucket
						}
						return status, *new(V), false, false
					}
					it := MapEntry[K, V]{
						entry: entryNoHash[K, V]{key: *key},
					}
					fn(noEscape(&it))
					if it.op != updateOp {
						v6EndWriteUnchanged(b, ctrl)
						return v6OK, *new(V), false, false
					}
					slot.WriteUnfenced(v6Entry[K, V]{key: *key, val: it.entry.val})
					ctrl = v6SetTag(ctrl, lane, tag)
					v6EndWriteModified(b, ctrl)
					table.size.Add(v6CntTombstones, ^uintptr(0))
					return v6OK, it.entry.val, false, false
				}
				tombstones &= tombstones - 1
			}
		}
		if ctrl != b.state.Load() {
			goto retryBucket
		}
	}
	return v6Full, *new(V), false, false
}

func (m *V6Map[K, V]) shrinkIfNeeded(old *v6Table[K, V]) {
	if m.rs.Load() != nil || m.table.Load() != old {
		return
	}
	nextLen, empty := probeShrinkLen(old.mask+1, m.minLen, v6SlotsPerBucket, &old.size,
		&old.allocating, v6CalcBucketLen, old.freezeAndCount)
	if nextLen != 0 {
		if !empty && nextLen < old.bucketLen() {
			nextLen = bucketShrinkLen(old.bucketLen(), nextLen, unsafe.Sizeof(v6Bucket{}))
		}
		m.startResize(old, nextLen, empty)
	}
}

func (m *V6Map[K, V]) resizeIfNeeded(table *v6Table[K, V]) {
	if v6EnableStoreInGrow && table.allocating.Load() != 0 {
		return
	}
	// Count tombstones toward growCap. A separate tombstone threshold
	// could force a full copy even when inserts can still reuse lanes.
	occupied := int(table.size.Value(v6CntOccupied))
	if occupied >= table.growCap {
		m.tryResize(table, occupied)
	}
}

// Grow preallocates space for sizeAdd additional entries based on the
// current live count. It does nothing if sizeAdd is non-positive or the
// table is already large enough.
//
// Call Grow before a batch of inserts. It does not raise the minimum set
// by [WithCapacity]. [V6Map.Shrink] or [WithAutoShrink] can reclaim
// this space, including during the batch.
// Tombstones can cause an earlier resize even after Grow.
func (m *V6Map[K, V]) Grow(sizeAdd int) {
	if sizeAdd <= 0 {
		return
	}
	table := m.table.Load()
	if table == nil {
		table = m.slowInit()
	}
	for {
		if rs := m.rs.Load(); rs != nil {
			rs.latch.Wait()
			table = m.table.Load()
			continue
		}
		occupied := int(table.size.Value(v6CntOccupied))
		tombstones := int(table.size.Value(v6CntTombstones))
		live := max(occupied-tombstones, 0)
		newLen := v6CalcBucketLen(live + sizeAdd)
		if newLen <= table.bucketLen() {
			return
		}
		table = m.tryResizeLen(table, newLen)
	}
}

// Shrink reduces the table to fit the current live entries, subject to
// the minimum set by [WithCapacity]. It can reclaim space reserved by
// [V6Map.Grow] and works whether or not [WithAutoShrink] is enabled.
func (m *V6Map[K, V]) Shrink() {
	table := m.table.Load()
	if table == nil {
		return
	}
	for {
		if rs := m.rs.Load(); rs != nil {
			rs.latch.Wait()
			table = m.table.Load()
			if table == nil {
				return
			}
			continue
		}
		if table.bucketLen() <= m.minLen {
			return
		}
		occupied := int(table.size.Value(v6CntOccupied))
		tombstones := int(table.size.Value(v6CntTombstones))
		live := max(occupied-tombstones, 0)
		newLen := max(v6CalcBucketLen(live), m.minLen)
		if newLen >= table.bucketLen() {
			return
		}
		table = m.tryResizeLen(table, newLen)
	}
}

// tryResizeLen handles explicit Grow and Shrink requests.
func (m *V6Map[K, V]) tryResizeLen(old *v6Table[K, V], nextLen uintptr) *v6Table[K, V] {
	if table := m.table.Load(); table != old {
		return table
	}
	if !old.allocating.CompareAndSwap(0, probeAllocating) {
		return m.helpResize(old)
	}
	empty := false
	if nextLen < old.bucketLen() {
		// Include writes already inside old buckets. Unlike compaction,
		// an explicit Shrink asks for the smallest table that fits.
		live := old.freezeAndCount()
		nextLen = max(v6CalcBucketLen(live), m.minLen)
		empty = live == 0
	}
	return m.startResize(old, nextLen, empty)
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
func (m *V6Map[K, V]) CloneTo(clone *V6Map[K, V]) {
	clone.Clear()
	table := m.table.Load()
	if table == nil {
		return
	}
	clone.intKey = m.intKey
	clone.seed = m.seed
	clone.keyHash = m.keyHash
	clone.valEqual = m.valEqual
	clone.canDedup = m.canDedup
	clone.shrinkOn = m.shrinkOn
	clone.minLen = m.minLen
	occupied := int(table.size.Value(v6CntOccupied))
	tombstones := int(table.size.Value(v6CntTombstones))
	bucketLen := max(v6CalcBucketLen(max(occupied-tombstones, 0)), m.minLen)
	clone.table.Store(newV6Table[K, V](bucketLen))
	for k, v := range m.All() {
		clone.Store(k, v)
	}
}

func (m *V6Map[K, V]) tryResize(old *v6Table[K, V], occupied int) *v6Table[K, V] {
	if table := m.table.Load(); table != old {
		return table
	}
	if old.allocating.Load() != 0 || !old.allocating.CompareAndSwap(0, probeAllocating) {
		if v6EnableStoreInGrow && occupied != probeLimitReached {
			return old
		}
		return m.helpResize(old)
	}

	current := int(old.size.Value(v6CntOccupied))
	live := current - int(old.size.Value(v6CntTombstones))
	aggressive := occupied == probeLimitReached || v6EnableAggressiveGrow && current-occupied >= 2
	nextLen, empty := probeResizeLen(old.bucketLen(), m.minLen, live,
		aggressive, m.shrinkOn, v6CalcBucketLen, old.freezeAndCount, &old.allocating)
	if !empty && nextLen < old.bucketLen() {
		nextLen = bucketShrinkLen(old.bucketLen(), nextLen, unsafe.Sizeof(v6Bucket{}))
	}
	return m.startResize(old, nextLen, empty)
}

func (m *V6Map[K, V]) startResize(old *v6Table[K, V], nextLen uintptr, empty bool) *v6Table[K, V] {
	next := newV6Table[K, V](nextLen)
	if empty {
		return publishProbeTable(&m.table, old, next)
	}
	old.nextTable.Store(next)
	return m.helpResizeInto(old, next)
}

func (m *V6Map[K, V]) helpResize(old *v6Table[K, V]) *v6Table[K, V] {
	current, next := waitForProbeResize(&m.table, &old.nextTable, old, &old.allocating)
	if next == nil {
		return current
	}
	return m.helpResizeInto(old, next)
}

func (old *v6Table[K, V]) freezeAndCount() int {
	live := 0
	for i := range old.bucketLen() {
		tags := v6FreezeAndLoadTags(old.buckets.At(i))
		live += bits.OnesCount64(v6FullBits(tags))
	}
	return live
}

func (m *V6Map[K, V]) helpResizeInto(old, next *v6Table[K, V]) *v6Table[K, V] {
	// Grow and same-size compaction freeze as they copy. A shrink
	// has already frozen every source to determine its exact size.
	for {
		chunk := old.copyIdx.Add(1) - 1
		if chunk >= old.chunks {
			return waitForTableChange(&m.table, old, false)
		}
		copyMaxProbe := uintptr(0)
		start := uintptr(chunk) * old.chunkSz
		end := start + old.chunkSz
		copied := uintptr(0)
		for i := start; i < end; i++ {
			b := old.buckets.At(i)
			words := v6FreezeAndLoadTags(b)
			full := v6FullBits(words)
			for full != 0 {
				lane := v6FirstMarkedLane(full)
				e := old.entry(i, lane).ReadUnfenced()
				var hash uintptr
				if m.intKey {
					hash = intHash[K](noescape(unsafe.Pointer(&e.key)))
				} else {
					hash = m.keyHash(noescape(unsafe.Pointer(&e.key)), m.seed)
				}
				tag, insertStart := v6HashParts(hash, m.intKey, next.mask)
				var probe uintptr
				// The next table is not published until every chunk finishes, so no
				// public reader can observe a tag before its entry payload is written.
				// Other copiers only use the tag word to claim distinct lanes, so a
				// direct ctrl CAS is enough here; no write-window bit or version bump
				// is needed.
			appendToDest:
				for {
					bi := (insertStart + probe) & next.mask
					b := next.buckets.At(bi)
					for {
						ctrl := b.state.Load()
						empty := v6EmptyBits(ctrl)
						if empty == 0 {
							break
						}
						lane := v6FirstMarkedLane(empty)
						if !b.state.CompareAndSwap(ctrl, v6SetTag(ctrl, lane, tag)) {
							continue
						}
						next.entry(bi, lane).WriteUnfenced(e)
						break appendToDest
					}
					probe++
					if probe > next.mask {
						panicV6GrowFullTable()
					}
				}
				copied++
				if probe > copyMaxProbe {
					copyMaxProbe = probe
				}
				full &= full - 1
			}
		}
		if copied != 0 {
			next.size.Add(v6CntOccupied, copied)
		}
		recordMaxProbe(&next.copyMaxProbe, copyMaxProbe)
		if old.copyDone.Add(1) == old.chunks {
			next.probeLimit = copiedProbeLimit(next.mask+1, next.copyMaxProbe.Load())
			return publishProbeTable(&m.table, old, next)
		}
	}
}

//go:noinline
func (m *V6Map[K, V]) slowInit() *v6Table[K, V] {
	for {
		table := m.table.Load()
		if table != nil {
			return table
		}
		if m.initState.CompareAndSwap(0, 1) {
			table = m.table.Load()
			if table == nil {
				var cfg MapConfig
				m.init(noEscape(&cfg))
				table = m.table.Load()
			}
			return table
		}
		runtime.Gosched()
	}
}

//go:nosplit
func (m *V6Map[K, V]) hashKey(key *K) uintptr {
	if m.intKey {
		return intHash[K](noescape(unsafe.Pointer(key)))
	}
	return m.keyHash(noescape(unsafe.Pointer(key)), m.seed)
}

func newV6Table[K comparable, V any](bucketLen uintptr) *v6Table[K, V] {
	bucketLen = nextPowOf2(max(bucketLen, uintptr(v6MinBuckets)))
	slotLen := bucketLen * v6SlotsPerBucket
	growCap := int(float64(slotLen) * v6LoadFactor)
	cpus := maxProcs()
	chunks, chunkSz := probeResizeChunks(bucketLen, cpus, v6MinBuckets)
	buckets := makeUnsafeSlice[v6Bucket](bucketLen)
	entries := makeUnsafeSlice[SeqLockSlot[v6Entry[K, V]]](slotLen)
	activeSizeSlots := cpus
	table := &v6Table[K, V]{
		buckets:    buckets,
		entries:    entries,
		mask:       bucketLen - 1,
		probeLimit: min(bucketLen, calcProbeLimit(bucketLen)),
		stripeCap:  (growCap + int(activeSizeSlots) - 1) / int(activeSizeSlots),
		growCap:    growCap,
		size:       NewPooledLocalCounterN(v6CntTombstones + 1),
		chunks:     chunks,
		chunkSz:    chunkSz,
	}
	return table
}

//go:nosplit
func v6HashParts(hash uintptr, intKey bool, mask uintptr) (uint8, uintptr) {
	// V6 uses h2-format tags: the high bit marks a full lane and the lower
	// seven bits carry entropy. The lost tag bit buys a cheaper SWAR full-lane
	// test: v6FullBits can be just a high-bit mask.
	if intKey {
		mixed := uint64(hash) * uint64(0x9e3779b97f4a7c15)
		tag := h2(uintptr(mixed >> 56))
		return tag, uintptr(mixed>>32) & mask
	}
	return h2(hash), h1(hash) & mask
}

//go:nosplit
func v6CalcBucketLen(capacity int) uintptr {
	if capacity <= 0 {
		return v6MinBuckets
	}
	const invLoadFactor = 1 / v6LoadFactor
	needSlots := uintptr(float64(capacity+1) * invLoadFactor)
	needBuckets := (needSlots + v6SlotsPerBucket - 1) / v6SlotsPerBucket
	return nextPowOf2(max(needBuckets, uintptr(v6MinBuckets)))
}

//go:nosplit
func (table *v6Table[K, V]) bucketLen() uintptr {
	return table.mask + 1
}

//go:nosplit
func (table *v6Table[K, V]) entry(bucketIdx, lane uintptr) *SeqLockSlot[v6Entry[K, V]] {
	return table.entries.At(bucketIdx*v6SlotsPerBucket + lane)
}

func v6BeginWriteWithCtrl(b *v6Bucket, ctrl uint64) (uint64, v6Status) {
	if ctrl&v6FrozenMask != 0 {
		return 0, v6Frozen
	}
	if ctrl&v6WritingMask != 0 {
		return 0, v6Retry
	}
	if !b.state.CompareAndSwap(ctrl, ctrl|v6WritingMask) {
		return 0, v6Retry
	}
	return ctrl, v6OK
}

func v6EndWriteUnchanged(b *v6Bucket, ctrl uint64) {
	b.state.Store(ctrl)
}

func v6EndWriteModified(b *v6Bucket, ctrl uint64) {
	b.state.Store(v6BumpCtrl(ctrl))
}

func v6FreezeAndLoadTags(b *v6Bucket) uint64 {
	for {
		ctrl := b.state.Load()
		if ctrl&v6FrozenMask != 0 {
			return ctrl
		}
		if ctrl&v6WritingMask != 0 {
			continue
		}
		// Tags and the frozen bit share this word. One CAS excludes writers
		// while letting readers keep using the frozen bucket.
		if b.state.CompareAndSwap(ctrl, v6BumpCtrl(ctrl|v6FrozenMask)) {
			return ctrl
		}
	}
}

// v6BumpCtrl increments the version portion of the control word.
// Note: We do not need to clear v6WritingMask here because the returned
// ctrl from beginWrite does not have the writing mask set, and we just
// add v6VersionInc to it.
//
//go:nosplit
func v6BumpCtrl(ctrl uint64) uint64 {
	return ctrl + v6VersionInc
}

//go:nosplit
func v6SetTag(state uint64, lane uintptr, tag uint8) uint64 {
	return setByte(state, tag, lane)
}

//go:nosplit
func v6MatchBits(words uint64, tag uint8) uint64 {
	// The match path verifies candidate lanes with the full key after taking a
	// ctrl snapshot, so the fast SWAR zero check may return harmless false
	// positives. Empty/deleted checks below must be exact because they
	// control probe termination and tombstone reuse.
	return v6MaybeZeroByteBits(words ^ v6BroadcastTag(tag))
}

//go:nosplit
func v6EmptyBits(words uint64) uint64 {
	// Empty (0) has bits 7 and 0 clear. Deleted (1) and full (0x80..0xff) do not.
	return ^(words | words<<7) & v6LaneMarkerMask
}

//go:nosplit
func v6DeletedBits(words uint64) uint64 {
	return (words << 7) &^ words & v6LaneMarkerMask
}

// v6InsertLane prefers a deleted lane in the same bucket snapshot when the
// bucket also has an empty lane, so absence is still proven by that snapshot.
// Reusing deleted lanes from earlier buckets would need a cross-bucket proof
// under concurrent delete/insert races.
//
//go:nosplit
func v6InsertLane(ctrl, empty uint64) (uintptr, bool) {
	if v6EnableTerminalTombstoneReuse {
		if deleted := v6DeletedBits(ctrl); deleted != 0 {
			return v6FirstMarkedLane(deleted), true
		}
	}
	return v6FirstMarkedLane(empty), false
}

//go:nosplit
func v6FullBits(words uint64) uint64 {
	// Full tags use the h2 byte format and always carry the high bit. Empty (0)
	// and deleted (1) never do, so a high-bit mask is enough here.
	return words & v6LaneMarkerMask
}

//go:nosplit
func v6BroadcastTag(tag uint8) uint64 {
	return uint64(tag) * v6TagByteLow
}

//go:nosplit
func v6MaybeZeroByteBits(words uint64) uint64 {
	return (words - v6TagByteLow) &^ words & v6LaneMarkerMask
}

//go:nosplit
func v6FirstMarkedLane(marked uint64) uintptr {
	return uintptr(bits.TrailingZeros64(marked)) >> 3
}

//go:noinline
func panicV6ValueNotComparable() {
	panic("cc: value is not comparable; use WithValueEqual")
}

//go:noinline
func panicV6GrowFullTable() {
	panic("cc: V6Map grow produced a full table")
}
