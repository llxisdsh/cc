//go:build !race && ((go1.26 && !go1.28 && amd64 && goexperiment.simd) || (go1.28 && goexperiment.simdstable))

package cc

import (
	"encoding/binary"
	"math/bits"
	"math/rand/v2"
	"runtime"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/cpu"
)

const (
	// v28EnableIntKey enables the specialized integer hash/start path.
	v28EnableIntKey = true
	// v28EnableDedupVal skips publishing an update when the new value equals
	// the existing value and a value equality function is available.
	v28EnableDedupVal = true
	// v28EnableStoreInGrow lets a completed insert skip helping an
	// ongoing resize. A writer blocked by a full probe window must help.
	v28EnableStoreInGrow = false
	// v28EnableAggressiveGrow reserves extra space if other writers
	// insert between the occupancy sample and winning the resize.
	v28EnableAggressiveGrow = true
	// v28EnableSameKeyTombstoneReuse lets a Store revive a tombstone left by
	// the same key. When disabled, deletes clear both key and value while the
	// tombstone remains as a probe-continuation marker until resize compaction.
	v28EnableSameKeyTombstoneReuse = true
	// v28EnableTerminalTombstoneReuse lets an insert reuse a deleted lane in
	// the same bucket after an empty lane proves the key absent.
	v28EnableTerminalTombstoneReuse = true
	// v28EnableAutoWyHash replaces Go's built-in hasher for safe non-integer
	// key shapes where wyHash preserves == semantics.
	v28EnableAutoWyHash = true
)

const (
	v28MinBuckets = 8
	v28LoadFactor = 0.9375
	v28CtrlBytes  = 4
)

const (
	v28TagEmpty   = uint8(0)
	v28TagDeleted = uint8(1)
)

const (
	// V28 previously experimented with an overflow/probe-continuation hint in
	// ctrl. It helped some miss-heavy probes terminate earlier, but displaced
	// inserts had to update shared bucket metadata, adding atomic writes and
	// cache-line ownership traffic. Keep ctrl for version/frozen/writing only;
	// if miss-heavy workloads need a hint again, prefer a side structure.
	v28WritingMask = uint32(1) << 0
	v28FrozenMask  = uint32(1) << 1
	v28VersionMask = uint32(0xFFFFFFFC)
	v28VersionInc  = uint32(1) << 2
)

const (
	// occupied tracks physical lanes that are no longer Empty: Full + Tombstone.
	// tombstones tracks lanes currently in Deleted/Tombstone state, not total
	// delete operations.
	v28CntOccupied   = probeOccupied
	v28CntTombstones = probeTombstones
)

type v28Status uint8

const (
	v28OK v28Status = iota
	v28Full
	v28Retry
	v28Frozen
)

// V28Map is an experimental SIMD-probed open-addressed map.
//
// Each bucket is one SIMD vector: 12, 28 or 60 tags and a 32-bit control word.
// Entries are kept in a separate flat array and addressed by bucket/lane,
// so probing stays cache-dense while key/value storage remains contiguous.
// Reads use a bucket version snapshot; writes publish through a short
// per-bucket writing window, and resize freezes old buckets before copying them.
//
// With [WithAutoShrink], deletions and insertion-triggered tombstone
// compaction may shrink a sparse table.
//
// Integer keys use the fast integer hash path. For string keys and key types
// that Go marks as regular memory, V28Map automatically uses an internal
// wyhash-based hasher to avoid Go's AES-based built-in hash path, which can
// contend with SIMD probing on some CPUs. Other comparable key shapes keep Go's
// built-in hasher to preserve == semantics. Use [WithKeyHasherUnsafe] to
// supply other non-AES hashers for custom key types.
type V28Map[K comparable, V any] struct {
	_         noCopy
	table     atomic.Pointer[v28Table[K, V]]
	initState atomic.Uint32
	intKey    bool
	canDedup  bool
	shrinkOn  bool
	seed      uintptr
	keyHash   HashFunc
	valEqual  EqualFunc
	minLen    uintptr
}

// Writers check nextTable before probing. Keep it and the size counter's
// base and mask in the first eight words, ahead of the copy counters.
type v28Table[K comparable, V any] struct {
	buckets       unsafe.Pointer // Aligned base of packed [tags | ctrl] records, not pointers.
	entries       unsafeSlice[v28Entry[K, V]]
	mask          uintptr
	probeLimit    uintptr
	nextTable     atomic.Pointer[v28Table[K, V]]
	stripeCap     int
	size          PooledLocalCounterN
	growCap       int
	chunkSz       uintptr
	chunks        uint32
	allocating    atomic.Uint32  // 0 idle, 1 resize claimed, 2 waiter seen
	copyIdx       atomic.Uint32  // Next source chunk to claim
	copyDone      atomic.Uint32  // Completed source chunks
	copyMaxProbe  atomic.Uintptr // Longest probe while copying into this table
	bucketBacking unsafe.Pointer
}

// v28BucketRef is a temporary address, never stored in the bucket array.
// Each bucket occupies exactly one SIMD vector in a single byte allocation.
// The last four bytes hold ctrl, so their lanes never participate in probing.
// Example for a 32-byte vector:
//
// ┌───────────────────────────────────────────────────────────────────┐
// │                   28 × 8-bit h2 tags (224 bits)                   │
// │                            bytes 0-27                             │
// ├──────────────────────────────────────────────┬──────┬─────────────┤
// │              version (30 bits)               │frozen│   writing   │
// │                  bits 31-2                   │bit 1 │    bit 0    │
// └──────────────────────────────────────────────┴──────┴─────────────┘
type v28BucketRef struct {
	ptr   unsafe.Pointer
	slots uintptr
}

type v28Entry[K comparable, V any] struct {
	key K
	val V
}

func NewV28Map[K comparable, V any](options ...func(*MapConfig)) *V28Map[K, V] {
	var cfg MapConfig
	for _, o := range options {
		o(noEscape(&cfg))
	}
	m := &V28Map[K, V]{}
	m.init(noEscape(&cfg))
	return m
}

func (m *V28Map[K, V]) init(cfg *MapConfig) {
	v28CheckSIMD()
	if cfg.keyHash == nil {
		cfg.keyHash = parseKeyInterface[K]()
	}
	if cfg.valEqual == nil {
		cfg.valEqual = parseValueInterface[V]()
	}
	m.keyHash, m.valEqual, m.intKey = defaultHasher[K, V]()
	m.intKey = v28EnableIntKey && m.intKey
	if cfg.keyHash != nil {
		m.keyHash = cfg.keyHash
		m.intKey = false
	} else if !m.intKey {
		if keyHash := v28AutoWyHash[K](); keyHash != nil {
			m.keyHash = keyHash
		}
	}
	if cfg.valEqual != nil {
		m.valEqual = cfg.valEqual
	}
	m.canDedup = canDedupValue[V](m.valEqual, cfg.valEqual)
	m.shrinkOn = cfg.autoShrink
	m.seed = uintptr(rand.Uint64())
	m.minLen = v28CalcBucketLen(cfg.capacity)
	m.table.Store(newV28Table[K, V](m.minLen))
}

func (m *V28Map[K, V]) Load(key K) (value V, ok bool) {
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
	tag, start := v28HashParts(hash, m.intKey, table.mask)
	for probe := uintptr(0); probe < table.probeLimit; probe++ {
		bi := (start + probe) & table.mask
		b := table.bucket(bi, v28TagWords{}.Len())
		// spins := 0
	retryBucket:
		ctrl := b.ctrl().Load()
		if ctrl&v28WritingMask != 0 {
			// delay(&spins)
			goto retryBucket
		}
		words := v28LoadTagWords(b)
		match := v28Match(words, tag)
		for v28AnyMatch(match) {
			lane := v28FirstMatch(match)
			e := table.entries.At(bi*b.slots + lane)
			k, v := e.key, e.val
			ctrl2 := b.ctrl().Load()
			if ctrl != ctrl2 {
				goto retryBucket
			}
			if k == key {
				return v, true
			}
			match = v28NextMatch(match, lane)
		}
		if v28AnyMatch(v28Match(words, v28TagEmpty)) {
			if ctrl != b.ctrl().Load() {
				goto retryBucket
			}
			return *new(V), false
		}
	}
	return *new(V), false
}

func (m *V28Map[K, V]) Store(key K, value V) {
	m.store(&key, &value, false)
}

func (m *V28Map[K, V]) LoadOrStore(key K, value V) (actual V, loaded bool) {
	return m.store(&key, &value, true)
}

func (m *V28Map[K, V]) LoadAndUpdate(key K, value V) (previous V, loaded bool) {
	return m.update(noEscape(&key), &value, false)
}

func (m *V28Map[K, V]) LoadAndDelete(key K) (previous V, loaded bool) {
	return m.delete(noEscape(&key), true)
}

func (m *V28Map[K, V]) Delete(key K) {
	m.delete(noEscape(&key), false)
}

func (m *V28Map[K, V]) CompareAndSwap(key K, old V, new V) bool {
	table := m.table.Load()
	if table == nil {
		return false
	}
	if !m.canDedup {
		if m.valEqual == nil {
			panicV28ValueNotComparable()
		}
		_ = m.valEqual(noescape(unsafe.Pointer(&old)), noescape(unsafe.Pointer(&old)))
	}
	var hash uintptr
	if m.intKey {
		hash = intHash[K](noescape(unsafe.Pointer(&key)))
	} else {
		hash = m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
	}
	for {
		if next := table.nextTable.Load(); next != nil {
			table = m.helpResizeInto(table, next)
			if table == nil {
				return false
			}
			continue
		}
		status, swapped := m.compareAndSwapIn(table, noEscape(&key), hash, noEscape(&old), &new)
		switch status {
		case v28OK:
			return swapped
		case v28Frozen:
			table = m.helpResize(table)
		case v28Full:
			return false
		}
	}
}

func (m *V28Map[K, V]) CompareAndDelete(key K, old V) bool {
	table := m.table.Load()
	if table == nil {
		return false
	}
	if !m.canDedup {
		if m.valEqual == nil {
			panicV28ValueNotComparable()
		}
		_ = m.valEqual(noescape(unsafe.Pointer(&old)), noescape(unsafe.Pointer(&old)))
	}
	var hash uintptr
	if m.intKey {
		hash = intHash[K](noescape(unsafe.Pointer(&key)))
	} else {
		hash = m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
	}
	for {
		if next := table.nextTable.Load(); next != nil {
			table = m.helpResizeInto(table, next)
			if table == nil {
				return false
			}
			continue
		}
		status, deleted := m.compareAndDeleteIn(table, noEscape(&key), hash, noEscape(&old))
		switch status {
		case v28OK:
			return deleted
		case v28Frozen:
			table = m.helpResize(table)
		case v28Full:
			return false
		}
	}
}

func (m *V28Map[K, V]) Compute(key K, fn func(e *MapEntry[K, V])) (actual V, loaded bool) {
	table := m.table.Load()
	if table == nil {
		table = m.slowInit()
	}
	var hash uintptr
	if m.intKey {
		hash = intHash[K](noescape(unsafe.Pointer(&key)))
	} else {
		hash = m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
	}
	for {
		if next := table.nextTable.Load(); next != nil {
			table = m.helpResizeInto(table, next)
			continue
		}
		status, actual, loaded, shouldCheckResize := m.computeIn(table, &key, hash, fn)
		switch status {
		case v28OK:
			if shouldCheckResize {
				m.resizeIfNeeded(table)
			}
			return actual, loaded
		case v28Full:
			table = m.tryResize(table, probeLimitReached)
		case v28Frozen:
			table = m.helpResize(table)
		}
	}
}

func (m *V28Map[K, V]) Range(yield func(K, V) bool) {
	table := m.table.Load()
	if table == nil {
		return
	}

	type rangeEntry[K comparable, V any] struct {
		key K
		val V
	}

	var cache [v28MaxSlotsPerBucket]rangeEntry[K, V]
	for i := uintptr(0); i <= table.mask; i++ {
		b := table.bucket(i, v28TagWords{}.Len())
	retry:
		ctrl := b.ctrl().Load()
		if ctrl&v28WritingMask != 0 {
			goto retry
		}
		words := v28LoadTagWords(b)
		full := v28FullBits(words)
		cacheCount := 0
		for full != 0 {
			lane := v28FirstLane(full)
			e := table.entries.At(i*b.slots + lane)
			cache[cacheCount] = rangeEntry[K, V]{key: e.key, val: e.val}
			cacheCount++
			full &= full - 1
		}
		ctrl2 := b.ctrl().Load()
		if ctrl != ctrl2 {
			goto retry
		}
		for j := 0; j < cacheCount; j++ {
			if !yield(cache[j].key, cache[j].val) {
				return
			}
		}
	}
}

func (m *V28Map[K, V]) All() func(yield func(K, V) bool) {
	return m.Range
}

type v28MapStats struct {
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

func (m *V28Map[K, V]) stats() v28MapStats {
	table := m.table.Load()
	var occupied, tombstones uintptr
	if table != nil {
		occupied = table.size.Value(v28CntOccupied)
		tombstones = table.size.Value(v28CntTombstones)
	}
	stats := v28MapStats{
		Live:       occupied - tombstones,
		Occupied:   occupied,
		Tombstones: tombstones,
	}
	if table == nil {
		return stats
	}
	stats.Buckets = table.bucketLen()
	stats.Capacity = stats.Buckets * v28SlotsPerBucket
	for i := uintptr(0); i <= table.mask; i++ {
		b := table.bucket(i, v28TagWords{}.Len())
		words := v28LoadTagWords(b)
		full := v28FullBits(words)
		empty := v28EmptyBits(words)
		tombstones := v28DeletedBits(words)
		fullCount := uintptr(v28CountBits(full))
		stats.FullLanes += fullCount
		stats.EmptyLanes += uintptr(v28CountBits(empty))
		stats.TombstoneLanes += uintptr(v28CountBits(tombstones))
		if fullCount == v28SlotsPerBucket {
			stats.FullBuckets++
		}
		fullScan := full
		for fullScan != 0 {
			lane := v28FirstLane(fullScan)
			e := table.entries.At(i*b.slots + lane)
			var hash uintptr
			if m.intKey {
				hash = intHash[K](noescape(unsafe.Pointer(&e.key)))
			} else {
				hash = m.keyHash(noescape(unsafe.Pointer(&e.key)), m.seed)
			}
			_, start := v28HashParts(hash, m.intKey, table.mask)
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

func (m *V28Map[K, V]) Size() int {
	table := m.table.Load()
	if table == nil {
		return 0
	}
	occupied := int(table.size.Value(v28CntOccupied))
	tombstones := int(table.size.Value(v28CntTombstones))
	return max(occupied-tombstones, 0)
}

func (m *V28Map[K, V]) Clear() {
	if m.table.Load() == nil {
		return
	}
	m.table.Store(newV28Table[K, V](m.minLen))
}

func (m *V28Map[K, V]) store(key *K, val *V, onlyIfAbsent bool) (actual V, loaded bool) {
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
		if next := table.nextTable.Load(); next != nil {
			table = m.helpResizeInto(table, next)
			continue
		}
		status, actual, loaded, shouldCheckResize := m.storeIn(table, key, val, hash, onlyIfAbsent)
		switch status {
		case v28OK:
			if shouldCheckResize {
				m.resizeIfNeeded(table)
			}
			return actual, loaded
		case v28Full:
			table = m.tryResize(table, probeLimitReached)
		case v28Frozen:
			table = m.helpResize(table)
		}
	}
}

func (m *V28Map[K, V]) update(key *K, val *V, onlyIfAbsent bool) (previous V, loaded bool) {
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
		if next := table.nextTable.Load(); next != nil {
			table = m.helpResizeInto(table, next)
			if table == nil {
				return *new(V), false
			}
			continue
		}
		status, previous, loaded := m.updateIn(table, key, val, hash, onlyIfAbsent)
		switch status {
		case v28OK:
			return previous, loaded
		case v28Full:
			return *new(V), false
		case v28Frozen:
			table = m.helpResize(table)
		}
	}
}

func (m *V28Map[K, V]) storeIn(
	table *v28Table[K, V],
	key *K,
	val *V,
	hash uintptr,
	onlyIfAbsent bool,
) (v28Status, V, bool, bool) {
	tag, start := v28HashParts(hash, m.intKey, table.mask)
	for probe := uintptr(0); probe < table.probeLimit; probe++ {
		bi := (start + probe) & table.mask
		b := table.bucket(bi, v28TagWords{}.Len())
	retryBucket:
		ctrl := b.ctrl().Load()
		if ctrl&v28FrozenMask != 0 {
			return v28Frozen, *new(V), false, false
		}
		if ctrl&v28WritingMask != 0 {
			goto retryBucket
		}
		words := v28LoadTagWords(b)
		match := v28Match(words, tag)
		for v28AnyMatch(match) {
			lane := v28FirstMatch(match)
			e := table.entries.At(bi*b.slots + lane)
			k, v := e.key, e.val
			if ctrl != b.ctrl().Load() {
				goto retryBucket
			}
			if k == *key {
				if onlyIfAbsent {
					return v28OK, v, true, false
				}
				if v28EnableDedupVal && m.canDedup && m.valEqual(noescape(unsafe.Pointer(&v)), noescape(unsafe.Pointer(val))) {
					return v28OK, v, true, false
				}
				ctrl, status := v28BeginWriteWithCtrl(b, ctrl)
				if status != v28OK {
					if status == v28Retry {
						goto retryBucket
					}
					return status, *new(V), false, false
				}
				e.val = *val
				v28EndWriteModified(b, ctrl)
				return v28OK, v, true, false
			}
			match = v28NextMatch(match, lane)
		}
		if empty := v28Match(words, v28TagEmpty); v28AnyMatch(empty) {
			if ctrl != b.ctrl().Load() {
				goto retryBucket
			}
			ctrl, status := v28BeginWriteWithCtrl(b, ctrl)
			if status != v28OK {
				if status == v28Retry {
					goto retryBucket
				}
				return status, *new(V), false, false
			}
			lane, reuseDeleted := v28InsertLane(words, empty)
			e := table.entries.At(bi*b.slots + lane)
			e.key = *key
			e.val = *val
			v28StoreTag(b, lane, tag)
			v28EndWriteModified(b, ctrl)
			if reuseDeleted {
				table.size.Add(v28CntTombstones, ^uintptr(0))
				return v28OK, *val, false, false
			}
			local := table.size.Add(v28CntOccupied, 1)
			return v28OK, *val, false, int(local) >= table.stripeCap && !v28AnyMatch(v28NextMatch(empty, lane))
		}
		if v28EnableSameKeyTombstoneReuse {
			tombstones := v28Match(words, v28TagDeleted)
			for v28AnyMatch(tombstones) {
				lane := v28FirstMatch(tombstones)
				e := table.entries.At(bi*b.slots + lane)
				k := e.key
				if ctrl != b.ctrl().Load() {
					goto retryBucket
				}
				if k == *key {
					ctrl, status := v28BeginWriteWithCtrl(b, ctrl)
					if status != v28OK {
						if status == v28Retry {
							goto retryBucket
						}
						return status, *new(V), false, false
					}
					// Reinsertion owns the new key representation, even for +/-0.
					e.key = *key
					e.val = *val
					v28StoreTag(b, lane, tag)
					v28EndWriteModified(b, ctrl)
					table.size.Add(v28CntTombstones, ^uintptr(0))
					return v28OK, *val, false, false
				}
				tombstones = v28NextMatch(tombstones, lane)
			}
		}
		if ctrl != b.ctrl().Load() {
			goto retryBucket
		}
	}
	return v28Full, *new(V), false, false
}

func (m *V28Map[K, V]) updateIn(
	table *v28Table[K, V],
	key *K,
	val *V,
	hash uintptr,
	onlyIfAbsent bool,
) (v28Status, V, bool) {
	tag, start := v28HashParts(hash, m.intKey, table.mask)
	for probe := uintptr(0); probe < table.probeLimit; probe++ {
		bi := (start + probe) & table.mask
		b := table.bucket(bi, v28TagWords{}.Len())
	retryBucket:
		ctrl := b.ctrl().Load()
		if ctrl&v28FrozenMask != 0 {
			return v28Frozen, *new(V), false
		}
		if ctrl&v28WritingMask != 0 {
			goto retryBucket
		}
		words := v28LoadTagWords(b)
		match := v28Match(words, tag)
		for v28AnyMatch(match) {
			lane := v28FirstMatch(match)
			e := table.entries.At(bi*b.slots + lane)
			k, previous := e.key, e.val
			if ctrl != b.ctrl().Load() {
				goto retryBucket
			}
			if k == *key {
				if onlyIfAbsent {
					return v28OK, previous, true
				}
				if v28EnableDedupVal && m.canDedup && m.valEqual(noescape(unsafe.Pointer(&previous)), noescape(unsafe.Pointer(val))) {
					return v28OK, previous, true
				}
				ctrl, status := v28BeginWriteWithCtrl(b, ctrl)
				if status != v28OK {
					if status == v28Retry {
						goto retryBucket
					}
					return status, *new(V), false
				}
				e.val = *val
				v28EndWriteModified(b, ctrl)
				return v28OK, previous, true
			}
			match = v28NextMatch(match, lane)
		}
		if v28AnyMatch(v28Match(words, v28TagEmpty)) {
			if ctrl != b.ctrl().Load() {
				goto retryBucket
			}
			return v28OK, *new(V), false
		}
		if ctrl != b.ctrl().Load() {
			goto retryBucket
		}
	}
	return v28OK, *new(V), false
}

func (m *V28Map[K, V]) delete(key *K, needValue bool) (previous V, loaded bool) {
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
		if next := table.nextTable.Load(); next != nil {
			table = m.helpResizeInto(table, next)
			if table == nil {
				return *new(V), false
			}
			continue
		}
		status, previous, loaded := m.deleteIn(table, key, hash, needValue)
		switch status {
		case v28OK:
			return previous, loaded
		case v28Full:
			return *new(V), false
		case v28Frozen:
			table = m.helpResize(table)
		}
	}
}

func (m *V28Map[K, V]) deleteIn(
	table *v28Table[K, V],
	key *K,
	hash uintptr,
	needValue bool,
) (v28Status, V, bool) {
	tag, start := v28HashParts(hash, m.intKey, table.mask)
	for probe := uintptr(0); probe < table.probeLimit; probe++ {
		bi := (start + probe) & table.mask
		b := table.bucket(bi, v28TagWords{}.Len())
	retryBucket:
		ctrl := b.ctrl().Load()
		if ctrl&v28FrozenMask != 0 {
			return v28Frozen, *new(V), false
		}
		if ctrl&v28WritingMask != 0 {
			goto retryBucket
		}
		words := v28LoadTagWords(b)
		match := v28Match(words, tag)
		for v28AnyMatch(match) {
			lane := v28FirstMatch(match)
			e := table.entries.At(bi*b.slots + lane)
			k, v := e.key, e.val
			if ctrl != b.ctrl().Load() {
				goto retryBucket
			}
			if k == *key {
				ctrl, status := v28BeginWriteWithCtrl(b, ctrl)
				if status != v28OK {
					if status == v28Retry {
						goto retryBucket
					}
					return status, *new(V), false
				}
				var prev V
				if needValue {
					prev = v
				}
				if !v28EnableSameKeyTombstoneReuse {
					e.key = *new(K)
				}
				e.val = *new(V)
				v28StoreTag(b, lane, v28TagDeleted)
				v28EndWriteModified(b, ctrl)
				local := table.size.Add(v28CntTombstones, 1)
				if m.shrinkOn && table.mask >= m.minLen && probeShrinkSample(local, &table.size) {
					m.shrinkIfNeeded(table)
				}
				return v28OK, prev, true
			}
			match = v28NextMatch(match, lane)
		}
		if v28AnyMatch(v28Match(words, v28TagEmpty)) {
			if ctrl != b.ctrl().Load() {
				goto retryBucket
			}
			return v28OK, *new(V), false
		}
		if ctrl != b.ctrl().Load() {
			goto retryBucket
		}
	}
	return v28Full, *new(V), false
}

func (m *V28Map[K, V]) compareAndSwapIn(
	table *v28Table[K, V],
	key *K,
	hash uintptr,
	old *V,
	new *V,
) (v28Status, bool) {
	tag, start := v28HashParts(hash, m.intKey, table.mask)
	for probe := uintptr(0); probe < table.probeLimit; probe++ {
		bi := (start + probe) & table.mask
		b := table.bucket(bi, v28TagWords{}.Len())
	retryBucket:
		ctrl := b.ctrl().Load()
		if ctrl&v28FrozenMask != 0 {
			return v28Frozen, false
		}
		if ctrl&v28WritingMask != 0 {
			goto retryBucket
		}
		words := v28LoadTagWords(b)
		match := v28Match(words, tag)
		for v28AnyMatch(match) {
			lane := v28FirstMatch(match)
			e := table.entries.At(bi*b.slots + lane)
			k, cur := e.key, e.val
			if ctrl != b.ctrl().Load() {
				goto retryBucket
			}
			if k == *key {
				if !m.valEqual(noescape(unsafe.Pointer(&cur)), noescape(unsafe.Pointer(old))) {
					return v28OK, false
				}
				ctrl, status := v28BeginWriteWithCtrl(b, ctrl)
				if status != v28OK {
					if status == v28Retry {
						goto retryBucket
					}
					return status, false
				}
				e.val = *new
				v28EndWriteModified(b, ctrl)
				return v28OK, true
			}
			match = v28NextMatch(match, lane)
		}
		if v28AnyMatch(v28Match(words, v28TagEmpty)) {
			if ctrl != b.ctrl().Load() {
				goto retryBucket
			}
			return v28OK, false
		}
		if ctrl != b.ctrl().Load() {
			goto retryBucket
		}
	}
	return v28Full, false
}

func (m *V28Map[K, V]) compareAndDeleteIn(
	table *v28Table[K, V],
	key *K,
	hash uintptr,
	old *V,
) (v28Status, bool) {
	tag, start := v28HashParts(hash, m.intKey, table.mask)
	for probe := uintptr(0); probe < table.probeLimit; probe++ {
		bi := (start + probe) & table.mask
		b := table.bucket(bi, v28TagWords{}.Len())
	retryBucket:
		ctrl := b.ctrl().Load()
		if ctrl&v28FrozenMask != 0 {
			return v28Frozen, false
		}
		if ctrl&v28WritingMask != 0 {
			goto retryBucket
		}
		words := v28LoadTagWords(b)
		match := v28Match(words, tag)
		for v28AnyMatch(match) {
			lane := v28FirstMatch(match)
			e := table.entries.At(bi*b.slots + lane)
			k, cur := e.key, e.val
			if ctrl != b.ctrl().Load() {
				goto retryBucket
			}
			if k == *key {
				if !m.valEqual(noescape(unsafe.Pointer(&cur)), noescape(unsafe.Pointer(old))) {
					return v28OK, false
				}
				ctrl, status := v28BeginWriteWithCtrl(b, ctrl)
				if status != v28OK {
					if status == v28Retry {
						goto retryBucket
					}
					return status, false
				}
				if !v28EnableSameKeyTombstoneReuse {
					e.key = *new(K)
				}
				e.val = *new(V)
				v28StoreTag(b, lane, v28TagDeleted)
				v28EndWriteModified(b, ctrl)
				local := table.size.Add(v28CntTombstones, 1)
				if m.shrinkOn && table.mask >= m.minLen && probeShrinkSample(local, &table.size) {
					m.shrinkIfNeeded(table)
				}
				return v28OK, true
			}
			match = v28NextMatch(match, lane)
		}
		if v28AnyMatch(v28Match(words, v28TagEmpty)) {
			if ctrl != b.ctrl().Load() {
				goto retryBucket
			}
			return v28OK, false
		}
		if ctrl != b.ctrl().Load() {
			goto retryBucket
		}
	}
	return v28Full, false
}

func (m *V28Map[K, V]) computeIn(
	table *v28Table[K, V],
	key *K,
	hash uintptr,
	fn func(e *MapEntry[K, V]),
) (v28Status, V, bool, bool) {
	tag, start := v28HashParts(hash, m.intKey, table.mask)
	for probe := uintptr(0); probe < table.probeLimit; probe++ {
		bi := (start + probe) & table.mask
		b := table.bucket(bi, v28TagWords{}.Len())
	retryBucket:
		ctrl := b.ctrl().Load()
		if ctrl&v28FrozenMask != 0 {
			return v28Frozen, *new(V), false, false
		}
		if ctrl&v28WritingMask != 0 {
			goto retryBucket
		}
		words := v28LoadTagWords(b)
		match := v28Match(words, tag)
		for v28AnyMatch(match) {
			lane := v28FirstMatch(match)
			e := table.entries.At(bi*b.slots + lane)
			k, v := e.key, e.val
			if ctrl != b.ctrl().Load() {
				goto retryBucket
			}
			if k == *key {
				ctrl, status := v28BeginWriteWithCtrl(b, ctrl)
				if status != v28OK {
					if status == v28Retry {
						goto retryBucket
					}
					return status, *new(V), false, false
				}
				it := MapEntry[K, V]{
					entry:  entryNoHash[K, V]{key: k, val: v},
					loaded: true,
				}
				fn(noEscape(&it))
				switch it.op {
				case updateOp:
					e.val = it.entry.val
					v28EndWriteModified(b, ctrl)
					return v28OK, it.entry.val, true, false
				case deleteOp:
					if !v28EnableSameKeyTombstoneReuse {
						e.key = *new(K)
					}
					e.val = *new(V)
					v28StoreTag(b, lane, v28TagDeleted)
					v28EndWriteModified(b, ctrl)
					local := table.size.Add(v28CntTombstones, 1)
					if m.shrinkOn && table.mask >= m.minLen && probeShrinkSample(local, &table.size) {
						m.shrinkIfNeeded(table)
					}
					return v28OK, it.entry.val, true, false
				default:
					v28EndWriteUnchanged(b, ctrl)
					return v28OK, it.entry.val, true, false
				}
			}
			match = v28NextMatch(match, lane)
		}
		if empty := v28Match(words, v28TagEmpty); v28AnyMatch(empty) {
			if ctrl != b.ctrl().Load() {
				goto retryBucket
			}
			ctrl, status := v28BeginWriteWithCtrl(b, ctrl)
			if status != v28OK {
				if status == v28Retry {
					goto retryBucket
				}
				return status, *new(V), false, false
			}
			lane, reuseDeleted := v28InsertLane(words, empty)
			it := MapEntry[K, V]{
				entry: entryNoHash[K, V]{key: *key},
			}
			fn(noEscape(&it))
			if it.op != updateOp {
				v28EndWriteUnchanged(b, ctrl)
				return v28OK, *new(V), false, false
			}
			e := table.entries.At(bi*b.slots + lane)
			e.key = *key
			e.val = it.entry.val
			v28StoreTag(b, lane, tag)
			v28EndWriteModified(b, ctrl)
			if reuseDeleted {
				table.size.Add(v28CntTombstones, ^uintptr(0))
				return v28OK, it.entry.val, false, false
			}
			local := table.size.Add(v28CntOccupied, 1)
			return v28OK, it.entry.val, false, int(local) >= table.stripeCap && !v28AnyMatch(v28NextMatch(empty, lane))
		}
		if v28EnableSameKeyTombstoneReuse {
			tombstones := v28Match(words, v28TagDeleted)
			for v28AnyMatch(tombstones) {
				lane := v28FirstMatch(tombstones)
				e := table.entries.At(bi*b.slots + lane)
				k := e.key
				if ctrl != b.ctrl().Load() {
					goto retryBucket
				}
				if k == *key {
					ctrl, status := v28BeginWriteWithCtrl(b, ctrl)
					if status != v28OK {
						if status == v28Retry {
							goto retryBucket
						}
						return status, *new(V), false, false
					}
					it := MapEntry[K, V]{
						entry: entryNoHash[K, V]{key: *key},
					}
					fn(noEscape(&it))
					if it.op != updateOp {
						v28EndWriteUnchanged(b, ctrl)
						return v28OK, *new(V), false, false
					}
					e.key = *key
					e.val = it.entry.val
					v28StoreTag(b, lane, tag)
					v28EndWriteModified(b, ctrl)
					table.size.Add(v28CntTombstones, ^uintptr(0))
					return v28OK, it.entry.val, false, false
				}
				tombstones = v28NextMatch(tombstones, lane)
			}
		}
		if ctrl != b.ctrl().Load() {
			goto retryBucket
		}
	}
	return v28Full, *new(V), false, false
}

func (m *V28Map[K, V]) shrinkIfNeeded(old *v28Table[K, V]) {
	if m.table.Load() != old {
		return
	}
	nextLen, empty := probeShrinkLen(old.mask+1, m.minLen, v28SlotsPerBucket, &old.size,
		&old.allocating, v28CalcBucketLen, old.freezeAndCount)
	if nextLen != 0 {
		m.startResize(old, nextLen, empty)
	}
}

func (m *V28Map[K, V]) resizeIfNeeded(table *v28Table[K, V]) {
	if v28EnableStoreInGrow && table.allocating.Load() != 0 {
		return
	}
	// Count tombstones toward growCap. A separate tombstone threshold
	// could force a full copy even when inserts can still reuse lanes.
	occupied := int(table.size.Value(v28CntOccupied))
	if occupied >= table.growCap {
		m.tryResize(table, occupied)
	}
}

func (m *V28Map[K, V]) tryResize(old *v28Table[K, V], occupied int) *v28Table[K, V] {
	if table := m.table.Load(); table != old {
		return table
	}
	if old.allocating.Load() != 0 || !old.allocating.CompareAndSwap(0, probeAllocating) {
		if v28EnableStoreInGrow && occupied != probeLimitReached {
			return old
		}
		return m.helpResize(old)
	}

	current := int(old.size.Value(v28CntOccupied))
	live := current - int(old.size.Value(v28CntTombstones))
	aggressive := occupied == probeLimitReached || v28EnableAggressiveGrow && current-occupied >= 2
	nextLen, empty := probeResizeLen(old.bucketLen(), m.minLen, live,
		aggressive, m.shrinkOn, v28CalcBucketLen, old.freezeAndCount, &old.allocating)
	return m.startResize(old, nextLen, empty)
}

func (m *V28Map[K, V]) startResize(old *v28Table[K, V], nextLen uintptr, empty bool) *v28Table[K, V] {
	if !empty && nextLen < old.bucketLen() {
		nextLen = bucketShrinkLen(old.bucketLen(), nextLen, v28VectorBytes)
	}
	next := newV28Table[K, V](nextLen)
	if empty {
		return publishProbeTable(&m.table, old, next)
	}
	old.nextTable.Store(next)
	return m.helpResizeInto(old, next)
}

func (m *V28Map[K, V]) helpResize(old *v28Table[K, V]) *v28Table[K, V] {
	current, next := waitForProbeResize(&m.table, &old.nextTable, old, &old.allocating)
	if next == nil {
		return current
	}
	return m.helpResizeInto(old, next)
}

func (old *v28Table[K, V]) freezeAndCount() int {
	live := 0
	for i := range old.bucketLen() {
		words := v28FreezeAndLoadTags(old.bucket(i, v28TagWords{}.Len()))
		live += v28CountBits(v28FullBits(words))
	}
	return live
}

func (m *V28Map[K, V]) helpResizeInto(old, next *v28Table[K, V]) *v28Table[K, V] {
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
			b := old.bucket(i, v28TagWords{}.Len())
			words := v28FreezeAndLoadTags(b)
			full := v28FullBits(words)
			for full != 0 {
				lane := v28FirstLane(full)
				e := old.entries.At(i*b.slots + lane)
				var hash uintptr
				if m.intKey {
					hash = intHash[K](noescape(unsafe.Pointer(&e.key)))
				} else {
					hash = m.keyHash(noescape(unsafe.Pointer(&e.key)), m.seed)
				}
				tag, insertStart := v28HashParts(hash, m.intKey, next.mask)
				var probe uintptr
				// The next table is not published until every chunk finishes, so no
				// public reader can observe a tag before its entry payload is written.
				// Other copiers only use tag bytes to claim distinct lanes. V28 keeps
				// tags outside ctrl, so reserve one empty tag byte with an aligned
				// 32-bit CAS instead of taking the bucket write window.
			appendToDest:
				for {
					bi := (insertStart + probe) & next.mask
					b := next.bucket(bi, v28TagWords{}.Len())
					for {
						words := v28LoadTagWords(b)
						lane := v28FirstMatch(v28Match(words, v28TagEmpty))
						if lane >= b.slots {
							break
						}
						wordBase := lane &^ 3
						shift := uint((lane & 3) * 8)
						if cpu.IsBigEndian {
							shift = 24 - shift
						}
						mask := uint32(0xff) << shift
						wordp := (*uint32)(unsafe.Add(b.ptr, wordBase))
						word := atomic.LoadUint32(wordp)
						if word&mask != 0 {
							continue
						}
						if !atomic.CompareAndSwapUint32(wordp, word, word|uint32(tag)<<shift) {
							continue
						}
						dst := next.entries.At(bi*b.slots + lane)
						dst.key = e.key
						dst.val = e.val
						break appendToDest
					}
					probe++
					if probe > next.mask {
						panicV28GrowFullTable()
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
			next.size.Add(v28CntOccupied, copied)
		}
		recordMaxProbe(&next.copyMaxProbe, copyMaxProbe)
		if old.copyDone.Add(1) == old.chunks {
			next.probeLimit = copiedProbeLimit(next.mask+1, next.copyMaxProbe.Load())
			return publishProbeTable(&m.table, old, next)
		}
	}
}

//go:noinline
func (m *V28Map[K, V]) slowInit() *v28Table[K, V] {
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
func (m *V28Map[K, V]) hashKey(key *K) uintptr {
	if m.intKey {
		return intHash[K](noescape(unsafe.Pointer(key)))
	}
	return m.keyHash(noescape(unsafe.Pointer(key)), m.seed)
}

func v28AutoWyHash[K comparable]() HashFunc {
	if !v28EnableAutoWyHash {
		return nil
	}
	keyType := iTypeOf((map[K]struct{})(nil)).MapType().Key
	if keyType.Kind_&v28KindMask == v28KindString {
		return wyHashStr
	}
	if keyType.TFlag&v28TFlagRegularMem != 0 {
		return func(ptr unsafe.Pointer, seed uintptr) uintptr {
			return wyHashMem(ptr, unsafe.Sizeof(*new(K)), seed)
		}
	}
	return nil
}

func newV28Table[K comparable, V any](bucketLen uintptr) *v28Table[K, V] {
	bucketLen = nextPowOf2(max(bucketLen, uintptr(v28MinBuckets)))
	slotLen := bucketLen * v28SlotsPerBucket
	growCap := int(float64(slotLen) * v28LoadFactor)
	cpus := maxProcs()
	chunks, chunkSz := probeResizeChunks(bucketLen, cpus, v28MinBuckets)
	buckets, bucketBacking := makeV28Buckets(bucketLen)
	entries := makeUnsafeSlice[v28Entry[K, V]](slotLen)
	activeSizeSlots := cpus
	table := &v28Table[K, V]{
		buckets:       buckets,
		entries:       entries,
		mask:          bucketLen - 1,
		probeLimit:    min(bucketLen, calcProbeLimit(bucketLen)),
		stripeCap:     (growCap + int(activeSizeSlots) - 1) / int(activeSizeSlots),
		growCap:       growCap,
		size:          NewPooledLocalCounterN(v28CntTombstones + 1),
		chunks:        chunks,
		chunkSz:       chunkSz,
		bucketBacking: bucketBacking,
	}
	return table
}

func makeV28Buckets(bucketLen uintptr) (unsafe.Pointer, unsafe.Pointer) {
	align := v28VectorBytes
	backing := make([]byte, bucketLen*align+align-1)
	basePtr := unsafe.Pointer(unsafe.SliceData(backing))
	return unsafe.Add(basePtr, -uintptr(basePtr)&(align-1)), basePtr
}

//go:nosplit
func v28HashParts(hash uintptr, intKey bool, mask uintptr) (uint8, uintptr) {
	// V28 keeps separate SIMD tag bytes, so it does not need h2's high-bit full
	// marker. Use an 8-bit-ish tag (excluding empty/deleted) to reduce false
	// positives across lanes. Non-integer starts use the next hash bits so
	// tag and bucket selection do not overlap.
	if intKey {
		mixed := uint64(hash) * uint64(0x9e3779b97f4a7c15)
		tag := uint8(mixed >> 56)
		if tag < 2 {
			tag += 2
		}
		return tag, uintptr(mixed>>32) & mask
	}
	tag := uint8(hash)
	if tag < 2 {
		tag += 2
	}
	return tag, (hash >> 8) & mask
}

//go:nosplit
func v28CalcBucketLen(capacity int) uintptr {
	if capacity <= 0 {
		return v28MinBuckets
	}
	const invLoadFactor = 1 / v28LoadFactor
	needSlots := uintptr(float64(capacity+1) * invLoadFactor)
	needBuckets := (needSlots + v28SlotsPerBucket - 1) / v28SlotsPerBucket
	return nextPowOf2(max(needBuckets, uintptr(v28MinBuckets)))
}

//go:nosplit
func (table *v28Table[K, V]) bucketLen() uintptr {
	return table.mask + 1
}

//go:nosplit
func (table *v28Table[K, V]) bucket(i uintptr, width int) v28BucketRef {
	// Callers supply Len() from their SIMD specialization so both the
	// stride and the control word offset fold to constants.
	return v28BucketRef{
		ptr:   unsafe.Add(table.buckets, i*uintptr(width)),
		slots: uintptr(width - v28CtrlBytes),
	}
}

//go:nosplit
func (b v28BucketRef) ctrl() *atomic.Uint32 {
	return (*atomic.Uint32)(unsafe.Add(b.ptr, b.slots))
}

func v28BeginWriteWithCtrl(b v28BucketRef, ctrl uint32) (uint32, v28Status) {
	if ctrl&v28FrozenMask != 0 {
		return 0, v28Frozen
	}
	if ctrl&v28WritingMask != 0 {
		return 0, v28Retry
	}
	if !b.ctrl().CompareAndSwap(ctrl, ctrl|v28WritingMask) {
		return 0, v28Retry
	}
	return ctrl, v28OK
}

func v28EndWriteUnchanged(b v28BucketRef, ctrl uint32) {
	b.ctrl().Store(ctrl)
}

func v28EndWriteModified(b v28BucketRef, ctrl uint32) {
	b.ctrl().Store(v28BumpCtrl(ctrl))
}

func v28FreezeAndLoadTags(b v28BucketRef) v28TagWords {
	for {
		ctrl := b.ctrl().Load()
		if ctrl&v28FrozenMask != 0 {
			return v28LoadTagWords(b)
		}
		if ctrl&v28WritingMask != 0 {
			continue
		}
		// Freezing never modifies tags. One CAS excludes writers before
		// reading them, without an intermediate writing state.
		if b.ctrl().CompareAndSwap(ctrl, v28BumpCtrl(ctrl|v28FrozenMask)) {
			return v28LoadTagWords(b)
		}
	}
}

// v28BumpCtrl increments the version portion of the control word.
// Note: We do not need to clear v28WritingMask here because the returned
// ctrl from beginWrite does not have the writing mask set, and we just
// add v28VersionInc to it.
//
//go:nosplit
func v28BumpCtrl(ctrl uint32) uint32 {
	return ctrl + v28VersionInc
}

//go:nosplit
func v28StoreTag(b v28BucketRef, lane uintptr, tag uint8) {
	*(*uint8)(unsafe.Add(b.ptr, lane)) = tag
}

func v28EmptyBits(words v28TagWords) v28Bits {
	return v28MaskBits(v28Match(words, v28TagEmpty))
}

func v28DeletedBits(words v28TagWords) v28Bits {
	return v28MaskBits(v28Match(words, v28TagDeleted))
}

// v28InsertLane prefers a deleted lane in the same bucket snapshot when the
// bucket also has an empty lane, so absence is still proven by that snapshot.
// Reusing deleted lanes from earlier buckets would need a cross-bucket proof
// under concurrent delete/insert races.
func v28InsertLane(words v28TagWords, empty v28Mask) (uintptr, bool) {
	if v28EnableTerminalTombstoneReuse {
		if deleted := v28Match(words, v28TagDeleted); v28AnyMatch(deleted) {
			return v28FirstMatch(deleted), true
		}
	}
	return v28FirstMatch(empty), false
}

// ============================================================================
// v28 Hash Utilities
// ============================================================================

const (
	v28KindMask        = iKind(0x1f)
	v28KindString      = iKind(24)
	v28TFlagRegularMem = iTFlag(1 << 3)
)

const (
	wyP0 = uint64(0xa0761d6478bd642f)
	wyP1 = uint64(0xe7037ed1a0b428db)
	wyP2 = uint64(0x8ebc6af09c88c6e3)
	wyP3 = uint64(0x589965cc75374cc3)
	wyP4 = uint64(0x1d8e4e27c47d124f)
)

//go:nosplit
func wyHashStr(ptr unsafe.Pointer, seed uintptr) uintptr {
	return uintptr(wyHashPtr(noEscape(unsafe.StringData(*(*string)(ptr))), len(*(*string)(ptr)), uint64(seed)))
}

//go:nosplit
func wyHashMem(ptr unsafe.Pointer, size uintptr, seed uintptr) uintptr {
	return uintptr(wyHashPtr((*byte)(noescape(ptr)), int(size), uint64(seed)))
}

//go:nosplit
func wyHashPtr(ptr *byte, n int, seed uint64) uint64 {
	if n == 0 {
		return seed
	}

	switch {
	case n < 4:
		return wyMul(wyMul(wyRead3(ptr, n)^seed^wyP0, seed^wyP1)^seed, uint64(n)^wyP4)
	case n <= 8:
		return wyMul(wyMul(uint64(wyRead32(ptr, 0))^seed^wyP0, uint64(wyRead32(ptr, n-4))^seed^wyP1)^seed, uint64(n)^wyP4)
	case n <= 16:
		return wyMul(wyMul(wyRead8Mix(ptr, 0)^seed^wyP0, wyRead8Mix(ptr, n-8)^seed^wyP1)^seed, uint64(n)^wyP4)
	case n <= 24:
		return wyMul(wyMul(wyRead8Mix(ptr, 0)^seed^wyP0, wyRead8Mix(ptr, 8)^seed^wyP1)^wyMul(wyRead8Mix(ptr, n-8)^seed^wyP2, seed^wyP3), uint64(n)^wyP4)
	case n <= 32:
		return wyMul(wyMul(wyRead8Mix(ptr, 0)^seed^wyP0, wyRead8Mix(ptr, 8)^seed^wyP1)^wyMul(wyRead8Mix(ptr, 16)^seed^wyP2, wyRead8Mix(ptr, n-8)^seed^wyP3), uint64(n)^wyP4)
	}

	see1 := seed
	i := 0
	for n-i > 256 {
		seed = wyMul(wyRead64(ptr, i)^seed^wyP0, wyRead64(ptr, i+8)^seed^wyP1) ^
			wyMul(wyRead64(ptr, i+16)^seed^wyP2, wyRead64(ptr, i+24)^seed^wyP3)
		see1 = wyMul(wyRead64(ptr, i+32)^see1^wyP1, wyRead64(ptr, i+40)^see1^wyP2) ^
			wyMul(wyRead64(ptr, i+48)^see1^wyP3, wyRead64(ptr, i+56)^see1^wyP0)
		seed = wyMul(wyRead64(ptr, i+64)^seed^wyP0, wyRead64(ptr, i+72)^seed^wyP1) ^
			wyMul(wyRead64(ptr, i+80)^seed^wyP2, wyRead64(ptr, i+88)^seed^wyP3)
		see1 = wyMul(wyRead64(ptr, i+96)^see1^wyP1, wyRead64(ptr, i+104)^see1^wyP2) ^
			wyMul(wyRead64(ptr, i+112)^see1^wyP3, wyRead64(ptr, i+120)^see1^wyP0)
		seed = wyMul(wyRead64(ptr, i+128)^seed^wyP0, wyRead64(ptr, i+136)^seed^wyP1) ^
			wyMul(wyRead64(ptr, i+144)^seed^wyP2, wyRead64(ptr, i+152)^seed^wyP3)
		see1 = wyMul(wyRead64(ptr, i+160)^see1^wyP1, wyRead64(ptr, i+168)^see1^wyP2) ^
			wyMul(wyRead64(ptr, i+176)^see1^wyP3, wyRead64(ptr, i+184)^see1^wyP0)
		seed = wyMul(wyRead64(ptr, i+192)^seed^wyP0, wyRead64(ptr, i+200)^seed^wyP1) ^
			wyMul(wyRead64(ptr, i+208)^seed^wyP2, wyRead64(ptr, i+216)^seed^wyP3)
		see1 = wyMul(wyRead64(ptr, i+224)^see1^wyP1, wyRead64(ptr, i+232)^see1^wyP2) ^
			wyMul(wyRead64(ptr, i+240)^see1^wyP3, wyRead64(ptr, i+248)^see1^wyP0)
		i += 256
	}

	for n-i > 32 {
		seed = wyMul(wyRead64(ptr, i)^seed^wyP0, wyRead64(ptr, i+8)^seed^wyP1)
		see1 = wyMul(wyRead64(ptr, i+16)^see1^wyP2, wyRead64(ptr, i+24)^see1^wyP3)
		i += 32
	}

	tail := n - i
	switch {
	case tail < 4:
		seed = wyMul(wyRead3At(ptr, i, tail)^seed^wyP0, seed^wyP1)
	case tail <= 8:
		seed = wyMul(uint64(wyRead32(ptr, i))^seed^wyP0, uint64(wyRead32(ptr, n-4))^seed^wyP1)
	case tail <= 16:
		seed = wyMul(wyRead8Mix(ptr, i)^seed^wyP0, wyRead8Mix(ptr, n-8)^seed^wyP1)
	case tail <= 24:
		seed = wyMul(wyRead8Mix(ptr, i)^seed^wyP0, wyRead8Mix(ptr, i+8)^seed^wyP1)
		see1 = wyMul(wyRead8Mix(ptr, n-8)^see1^wyP2, see1^wyP3)
	default:
		seed = wyMul(wyRead8Mix(ptr, i)^seed^wyP0, wyRead8Mix(ptr, i+8)^seed^wyP1)
		see1 = wyMul(wyRead8Mix(ptr, i+16)^see1^wyP2, wyRead8Mix(ptr, n-8)^see1^wyP3)
	}

	return wyMul(seed^see1, uint64(n)^wyP4)
}

//go:nosplit
func wyMul(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

//go:nosplit
func wyRead3(ptr *byte, n int) uint64 {
	return wyRead3At(ptr, 0, n)
}

//go:nosplit
func wyRead3At(ptr *byte, i int, n int) uint64 {
	return uint64(*(*byte)(unsafe.Add(unsafe.Pointer(ptr), i)))<<16 |
		uint64(*(*byte)(unsafe.Add(unsafe.Pointer(ptr), i+(n>>1))))<<8 |
		uint64(*(*byte)(unsafe.Add(unsafe.Pointer(ptr), i+n-1)))
}

//go:nosplit
func wyRead8Mix(ptr *byte, i int) uint64 {
	return uint64(wyRead32(ptr, i))<<32 | uint64(wyRead32(ptr, i+4))
}

//go:nosplit
func wyRead64(ptr *byte, i int) uint64 {
	return binary.NativeEndian.Uint64((*[8]byte)(unsafe.Add(unsafe.Pointer(ptr), i))[:])
}

//go:nosplit
func wyRead32(ptr *byte, i int) uint32 {
	return binary.NativeEndian.Uint32((*[4]byte)(unsafe.Add(unsafe.Pointer(ptr), i))[:])
}

//go:noinline
func panicV28ValueNotComparable() {
	panic("cc: value is not comparable; use WithValueEqual")
}

//go:noinline
func panicV28GrowFullTable() {
	panic("cc: V28Map grow produced a full table")
}
