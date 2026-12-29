//go:build !race

package cc

import (
	"math/rand/v2"
	"runtime"
	"sync/atomic"
	"unsafe"
)

const (
	// ofhtEnableIntKey enables specialized fast path optimizations for integer keys.
	ofhtEnableIntKey = true
	// ofhtEnableDedupVal enables deduplication checks for identical values.
	ofhtEnableDedupVal = true
	// ofhtEnableAggressiveGrow doubles resize slack when table allocation observes
	// concurrent inserts after the resize trigger.
	ofhtEnableAggressiveGrow = true
	// ofhtEnableStoreInGrow lets a completed insert skip helping an
	// ongoing resize. A writer blocked by a full probe window must help.
	// With it off, writers can copy other chunks while a copier waits
	// for a busy slot to become safe to freeze.
	ofhtEnableStoreInGrow = false
	// ofhtEnableSameKeyTombstoneReuse lets a Store revive a tombstone left by
	// the same key. When disabled, deletes clear both key and value while the
	// tombstone remains as a probe-continuation marker until resize compaction.
	//
	// Do not add a V6-style terminal tombstone reuse switch here without fresh
	// proof and benchmarks. In a serial probe, reaching Empty can prove that an
	// earlier Deleted slot is reusable. In OFHT's optimistic per-slot protocol,
	// the earlier tombstone and the later empty slot are not covered by one
	// bucket snapshot; reusing the tombstone would need a second validation pass
	// over the probe chain to avoid racing with a concurrent insert of the same
	// key. That validation adds retry and cache traffic, while resize compaction
	// already removes tombstones in the common recovery path.
	ofhtEnableSameKeyTombstoneReuse = true
)

const (
	// ofhtMinSlots is the minimum number of slots in a table.
	ofhtMinSlots = 128
	// ofhtLoadFactor must be a multiple of 1/8, such as 0.5, 0.625, 0.75, 0.875, etc.
	ofhtLoadFactor = 0.625
	// ofhtGrowCheckMask is used as a bitwise AND mask to sample the local size counter.
	// This reduces the overhead of checking the global size on every insertion.
	// It MUST be strictly smaller than the initial grow threshold.
	// If this mask is too large, the table could fill up
	// or hit the probe threshold before sampling the global size in highly
	// concurrent cold starts.
	ofhtGrowCheckMask = ofhtMinSlots/8 - 1
)

// OFHTMap is an experimental optimistic flat hash table.
//
// It uses open addressing with linear probing. Each table slot stores the key
// and value inline, plus a control word containing the slot state, a 32-bit
// hash fragment, a version counter, and a frozen bit used during resize.
//
// Concurrency model:
//   - Loads read a slot optimistically: control word, key/value, then control
//     word again. If the control word changed or the slot is busy, the load
//     retries that slot.
//   - Writes reserve a slot by CASing its control word to busy, update the
//     inline key/value fields, then publish a full or deleted control word.
//   - Resize freezes old slots before copying their contents. Only the last
//     copier publishes the new table. Shrinking also requires a count of live
//     entries after freezing all slots.
//   - Deleted slots remain tombstones. With same-key tombstone reuse enabled,
//     the slot keeps its key but clears its value so only the original key may
//     revive its own tombstone; arbitrary tombstone reuse could hide an equal
//     key later in the probe sequence. Tombstones count as occupied until
//     compaction. If [WithAutoShrink] is enabled, deletions and compaction
//     during insertion may shrink a sparse table.
//   - Probing is bounded by a per-table probeLimit. Exhausting it triggers a
//     resize, and the published next-table limit is derived from the largest
//     probe distance observed during copy.
//
// Compared with [DWHTMap], OFHTMap avoids per-entry heap allocation by storing
// keys and values inline. Slot updates use the optimistic busy-state protocol
// described above instead of publishing a control word and entry pointer with
// double-word CAS.
//
// OFHTMap is zero-value ready.
// This implementation is built only for !race targets; race builds expose
// OFHTMap as an alias of [Map].
type OFHTMap[K comparable, V any] struct {
	_         noCopy
	table     atomic.Pointer[ofhtTable[K, V]]
	initState atomic.Uint32
	intKey    bool
	canDedup  bool
	shrinkOn  bool
	seed      uintptr
	keyHash   HashFunc
	valEqual  EqualFunc
	minLen    uintptr
}

// Keep slot lookup and size counter addressing in the first eight words.
// Resize helpers update copyIdx and copyDone farther down the header.
type ofhtTable[K comparable, V any] struct {
	slots        unsafeSlice[ofhtSlot[K, V]]
	mask         uintptr
	probeLimit   uintptr
	nextTable    atomic.Pointer[ofhtTable[K, V]]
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

type ofhtSlot[K comparable, V any] struct {
	ctrl atomic.Uint64
	key  SeqLockSlot[K]
	val  SeqLockSlot[V]
}

const (
	ofhtStateMask    = uint64(0x3)
	ofhtStateEmpty   = uint64(0)
	ofhtStateFull    = uint64(1)
	ofhtStateDeleted = uint64(2)
	ofhtStateBusy    = uint64(3)

	ofhtH2Shift = 2
	ofhtH2Mask  = uint64(0xFFFFFFFF)

	// ctrl layout:
	// ┌────────────────────────┬──────┬──────────────────────────┬────────┐
	// │   version (29 bits)    │frozen│ hash fragment (32 bits)  │ state  │
	// │       bits 63-35       │bit 34│        bits 33-2         │bits 1-0│
	// └────────────────────────┴──────┴──────────────────────────┴────────┘
	// The version is part of the CAS expected ctrl word, so stale CAS
	// attempts are rejected after a delete/revive/update cycle unless the
	// per-slot version wraps back to the same value.
	// Placing the version at the absolute highest bits allows natural uint64
	// arithmetic overflow without corrupting the frozen bit or other flags.
	ofhtFrozen       = uint64(1) << 34
	ofhtVersionShift = 35
	ofhtVersionInc   = uint64(1) << ofhtVersionShift
)

type ofhtStoreStatus uint8

const (
	ofhtStoreOK ofhtStoreStatus = iota
	ofhtStoreFrozen
	ofhtStoreFull
)

const (
	// occupied tracks physical slots that are no longer Empty.
	ofhtCntOccupied   = probeOccupied
	ofhtCntTombstones = probeTombstones
)

// NewOFHTMap creates an experimental OFHT-style map.
func NewOFHTMap[K comparable, V any](options ...func(*MapConfig)) *OFHTMap[K, V] {
	var cfg MapConfig
	for _, o := range options {
		o(noEscape(&cfg))
	}
	m := &OFHTMap[K, V]{}
	m.init(noEscape(&cfg))
	return m
}

func (m *OFHTMap[K, V]) init(cfg *MapConfig) {
	if cfg.keyHash == nil {
		cfg.keyHash = parseKeyInterface[K]()
	}
	if cfg.valEqual == nil {
		cfg.valEqual = parseValueInterface[V]()
	}

	m.keyHash, m.valEqual, m.intKey = defaultHasher[K, V]()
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
	m.minLen = ofhtCalcSlotLen(cfg.capacity)
	m.table.Store(newOFHTTable[K, V](m.minLen))
}

// Load returns the value for key and true if present.
// Otherwise, it returns the zero value of V and false.
func (m *OFHTMap[K, V]) Load(key K) (value V, ok bool) {
	table := m.table.Load()
	if table == nil {
		return *new(V), false
	}
	// Inline hashKey()
	var h uint32
	if ofhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = ofhtIntHash(hash)
	} else {
		hash := m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h = uint32(hash ^ (hash >> 32))
	}
	// var spins int
	start := ofhtStart(h, table.mask)
	limit := table.probeLimit
	for probe := uintptr(0); probe < limit; probe++ {
		// Eagerly trigger a resize if the probe sequence is too long,
		// preventing severe performance degradation due to clustering.
		slot := table.slots.At((start + probe) & table.mask)
		ctrl := slot.ctrl.Load()
		state := ofhtCtrlState(ctrl)
		if state == ofhtStateFull {
			if ofhtCtrlH2(ctrl) != h {
				continue
			}
			k := slot.key.ReadUnfenced()
			v := slot.val.ReadUnfenced()
			ctrl2 := slot.ctrl.Load()
			if ctrl == ctrl2 {
				if k == key {
					return v, true
				}
			} else {
				// Slot was concurrently modified, retry this slot
				// delay(&spins)
				probe--
				continue
			}
		} else if state == ofhtStateEmpty {
			return *new(V), false
		} else if state == ofhtStateBusy {
			// delay(&spins)
			probe--
			continue
		}
	}
	return *new(V), false
}

// Store sets the value for key.
//
// Note: Store and other writes preserve the original key on update.
// If +0 matches a stored -0, Range still yields -0. Reinserting after
// deletion uses the new key.
func (m *OFHTMap[K, V]) Store(key K, value V) {
	table := m.table.Load()
	if table == nil {
		table = m.slowInit()
	}
	// Inline hashKey()
	var h uint32
	if ofhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = ofhtIntHash(hash)
	} else {
		hash := m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h = uint32(hash ^ (hash >> 32))
	}
	for {
		status, _, _ := m.storeInto(table, &key, &value, h, false)
		switch status {
		case ofhtStoreOK:
			return
		case ofhtStoreFrozen:
			table = m.helpResize(table)
		case ofhtStoreFull:
			table = m.tryResize(table, probeLimitReached)
		}
	}
}

// LoadOrStore returns the existing value for key, if any. Otherwise, it
// stores and returns value. The loaded result reports whether key was present.
func (m *OFHTMap[K, V]) LoadOrStore(key K, value V) (actual V, loaded bool) {
	table := m.table.Load()
	if table == nil {
		table = m.slowInit()
	}
	// Inline hashKey()
	var h uint32
	if ofhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = ofhtIntHash(hash)
	} else {
		hash := m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h = uint32(hash ^ (hash >> 32))
	}
	for {
		status, actual, loaded := m.storeInto(table, &key, &value, h, true)
		switch status {
		case ofhtStoreOK:
			return actual, loaded
		case ofhtStoreFrozen:
			table = m.helpResize(table)
		case ofhtStoreFull:
			table = m.tryResize(table, probeLimitReached)
		}
	}
}

// LoadAndUpdate replaces the value for key if present. It returns the
// previous value and reports whether key was present.
func (m *OFHTMap[K, V]) LoadAndUpdate(key K, value V) (previous V, loaded bool) {
	table := m.table.Load()
	if table == nil {
		return *new(V), false
	}
	// Inline hashKey()
	var h uint32
	if ofhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = ofhtIntHash(hash)
	} else {
		hash := m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h = uint32(hash ^ (hash >> 32))
	}
	for {
		status, prev, loaded := m.loadAndUpdateIn(table, &key, &value, h)
		switch status {
		case ofhtStoreOK:
			return prev, loaded
		case ofhtStoreFrozen:
			table = m.helpResize(table)
		case ofhtStoreFull:
			return *new(V), false
		}
	}
}

// Delete removes key from the map if present.
func (m *OFHTMap[K, V]) Delete(key K) {
	table := m.table.Load()
	if table == nil {
		return
	}
	// Inline hashKey()
	var h uint32
	if ofhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = ofhtIntHash(hash)
	} else {
		hash := m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h = uint32(hash ^ (hash >> 32))
	}
	for {
		status, _, _ := m.deleteFrom(table, &key, h, false)
		switch status {
		case ofhtStoreOK:
			return
		case ofhtStoreFrozen:
			table = m.helpResize(table)
		case ofhtStoreFull:
			return
		}
	}
}

// LoadAndDelete removes key and returns its previous value, if any.
// The loaded result reports whether key was present.
func (m *OFHTMap[K, V]) LoadAndDelete(key K) (previous V, loaded bool) {
	table := m.table.Load()
	if table == nil {
		return *new(V), false
	}
	// Inline hashKey()
	var h uint32
	if ofhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = ofhtIntHash(hash)
	} else {
		hash := m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h = uint32(hash ^ (hash >> 32))
	}
	for {
		status, prev, loaded := m.deleteFrom(table, &key, h, true)
		switch status {
		case ofhtStoreOK:
			return prev, loaded
		case ofhtStoreFrozen:
			table = m.helpResize(table)
		case ofhtStoreFull:
			return *new(V), false
		}
	}
}

// CompareAndSwap atomically replaces the value for key with new if the
// current value matches old. It reports whether the swap succeeded.
func (m *OFHTMap[K, V]) CompareAndSwap(key K, old V, new V) bool {
	table := m.table.Load()
	if table == nil {
		return false
	}
	if !m.canDedup {
		if m.valEqual == nil {
			panicOFHTValueNotComparable()
		}
		_ = m.valEqual(noescape(unsafe.Pointer(&old)), noescape(unsafe.Pointer(&old)))
	}
	// Inline hashKey()
	var h uint32
	if ofhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = ofhtIntHash(hash)
	} else {
		hash := m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h = uint32(hash ^ (hash >> 32))
	}
	for {
		status, swapped := m.compareAndSwapIn(
			table,
			&key,
			&old,
			&new,
			h,
		)
		switch status {
		case ofhtStoreOK:
			return swapped
		case ofhtStoreFrozen:
			table = m.helpResize(table)
		case ofhtStoreFull:
			return false
		}
	}
}

// CompareAndDelete atomically removes key if its value matches old.
// It reports whether the deletion succeeded.
func (m *OFHTMap[K, V]) CompareAndDelete(key K, old V) bool {
	table := m.table.Load()
	if table == nil {
		return false
	}
	if !m.canDedup {
		if m.valEqual == nil {
			panicOFHTValueNotComparable()
		}
		_ = m.valEqual(noescape(unsafe.Pointer(&old)), noescape(unsafe.Pointer(&old)))
	}
	// Inline hashKey()
	var h uint32
	if ofhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = ofhtIntHash(hash)
	} else {
		hash := m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h = uint32(hash ^ (hash >> 32))
	}
	for {
		status, deleted := m.compareAndDeleteIn(
			table,
			&key,
			&old,
			h,
		)
		switch status {
		case ofhtStoreOK:
			return deleted
		case ofhtStoreFrozen:
			table = m.helpResize(table)
		case ofhtStoreFull:
			return false
		}
	}
}

// Range calls yield for each key-value pair until yield returns false.
//
// Note: Range scans the table it starts with. It does not help with a
// concurrent resize and may miss entries inserted into the new table.
func (m *OFHTMap[K, V]) Range(yield func(K, V) bool) {
	table := m.table.Load()
	if table == nil {
		return
	}
	for i := uintptr(0); i <= table.mask; i++ {
		slot := table.slots.At(i)
	retry:
		ctrl := slot.ctrl.Load()
		state := ofhtCtrlState(ctrl)
		// Empty (0) and Deleted (2) clear bit 0; Full (1) and Busy (3) set it.
		if state&ofhtStateFull == 0 {
			continue
		}
		if state == ofhtStateBusy {
			goto retry
		}
		k := slot.key.ReadUnfenced()
		v := slot.val.ReadUnfenced()
		ctrl2 := slot.ctrl.Load()
		if ctrl != ctrl2 {
			goto retry
		}
		if !yield(k, v) {
			return
		}
	}
}

// All returns an iterator over the key-value pairs visited by [OFHTMap.Range].
//
//go:nosplit
func (m *OFHTMap[K, V]) All() func(yield func(K, V) bool) {
	return m.Range
}

// Size returns the approximate number of entries in the map.
func (m *OFHTMap[K, V]) Size() int {
	table := m.table.Load()
	if table == nil {
		return 0
	}
	return probeSize(&table.size)
}

// Clear removes all entries from the map.
func (m *OFHTMap[K, V]) Clear() {
	table := m.table.Load()
	if table == nil {
		return
	}
	m.table.Store(newOFHTTable[K, V](m.minLen))
}

//go:noinline
func (m *OFHTMap[K, V]) slowInit() *ofhtTable[K, V] {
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

func (m *OFHTMap[K, V]) storeInto(
	table *ofhtTable[K, V],
	key *K,
	val *V,
	h uint32,
	onlyIfAbsent bool,
) (ofhtStoreStatus, V, bool) {
	// var spins int
	start := ofhtStart(h, table.mask)
	limit := table.probeLimit
	for probe := uintptr(0); probe < limit; probe++ {
		// Eagerly trigger a resize if the probe sequence is too long,
		// preventing severe performance degradation due to clustering.
		slot := table.slots.At((start + probe) & table.mask)
		ctrl := slot.ctrl.Load()
		if ctrl&ofhtFrozen != 0 {
			return ofhtStoreFrozen, *new(V), false
		}
		state := ofhtCtrlState(ctrl)
		if state == ofhtStateFull {
			if ofhtCtrlH2(ctrl) != h {
				continue
			}
			k := slot.key.ReadUnfenced()
			v := slot.val.ReadUnfenced()
			ctrl2 := slot.ctrl.Load()
			if ctrl != ctrl2 {
				// delay(&spins)
				probe--
				continue
			}
			if k != *key {
				continue
			}
			if onlyIfAbsent {
				return ofhtStoreOK, v, true
			}
			if ofhtEnableDedupVal {
				if m.canDedup && m.valEqual(noescape(unsafe.Pointer(&v)), noescape(unsafe.Pointer(val))) {
					return ofhtStoreOK, v, true
				}
			}
			busyCtrl := (ctrl &^ ofhtStateMask) | ofhtStateBusy
			if !slot.ctrl.CompareAndSwap(ctrl, busyCtrl) {
				probe--
				continue
			}
			slot.val.WriteUnfenced(*val)
			slot.ctrl.Store(ofhtCtrlUpdate(busyCtrl))
			return ofhtStoreOK, *val, true
		} else if state == ofhtStateDeleted {
			if !ofhtEnableSameKeyTombstoneReuse {
				continue
			}
			// Only the same key may revive its own tombstone. Reusing an
			// arbitrary Deleted slot is unsafe: another goroutine may have
			// inserted the same key earlier in the probe sequence meanwhile.
			if ofhtCtrlH2(ctrl) != h {
				continue
			}
			k := slot.key.ReadUnfenced()
			ctrl2 := slot.ctrl.Load()
			if ctrl != ctrl2 {
				probe--
				continue
			}
			if k != *key {
				continue
			}
			busyCtrl := (ctrl &^ ofhtStateMask) | ofhtStateBusy
			if !slot.ctrl.CompareAndSwap(ctrl, busyCtrl) {
				probe--
				continue
			}
			// Reinsertion owns the new key representation, even for +/-0.
			slot.key.WriteUnfenced(*key)
			slot.val.WriteUnfenced(*val)
			slot.ctrl.Store(ofhtCtrlInsert(busyCtrl, h))
			table.size.Add(ofhtCntTombstones, ^uintptr(0))
			return ofhtStoreOK, *val, false
		} else if state == ofhtStateBusy {
			// delay(&spins)
			probe--
			continue
		} else if state == ofhtStateEmpty {
			busyCtrl := (ctrl &^ ofhtStateMask) | ofhtStateBusy
			if !slot.ctrl.CompareAndSwap(ctrl, busyCtrl) {
				probe--
				continue
			}
			slot.key.WriteUnfenced(*key)
			slot.val.WriteUnfenced(*val)
			slot.ctrl.Store(ofhtCtrlInsert(busyCtrl, h))
			// Tombstones already count as occupied. Sample the shard
			// updated by Add. A later Get could use a different P.
			local := table.size.Add(ofhtCntOccupied, 1)
			if local&ofhtGrowCheckMask == 0 && int(local) >= table.stripeCap {
				m.resizeIfNeeded(table)
			}
			return ofhtStoreOK, *val, false
		}
	}
	return ofhtStoreFull, *new(V), false
}

func (m *OFHTMap[K, V]) loadAndUpdateIn(
	table *ofhtTable[K, V],
	key *K,
	val *V,
	h uint32,
) (ofhtStoreStatus, V, bool) {
	start := ofhtStart(h, table.mask)
	limit := table.probeLimit
	for probe := uintptr(0); probe < limit; probe++ {
		slot := table.slots.At((start + probe) & table.mask)
		ctrl := slot.ctrl.Load()
		if ctrl&ofhtFrozen != 0 {
			return ofhtStoreFrozen, *new(V), false
		}
		state := ofhtCtrlState(ctrl)
		if state == ofhtStateFull {
			if ofhtCtrlH2(ctrl) != h {
				continue
			}
			k := slot.key.ReadUnfenced()
			prev := slot.val.ReadUnfenced()
			ctrl2 := slot.ctrl.Load()
			if ctrl != ctrl2 {
				probe--
				continue
			}
			if k != *key {
				continue
			}
			if ofhtEnableDedupVal {
				if m.canDedup && m.valEqual(noescape(unsafe.Pointer(&prev)), noescape(unsafe.Pointer(val))) {
					return ofhtStoreOK, prev, true
				}
			}
			busyCtrl := (ctrl &^ ofhtStateMask) | ofhtStateBusy
			if !slot.ctrl.CompareAndSwap(ctrl, busyCtrl) {
				probe--
				continue
			}

			slot.val.WriteUnfenced(*val)
			slot.ctrl.Store(ofhtCtrlUpdate(busyCtrl))
			return ofhtStoreOK, prev, true
		} else if state == ofhtStateEmpty {
			return ofhtStoreOK, *new(V), false
		} else if state == ofhtStateBusy {
			probe--
			continue
		}
	}
	return ofhtStoreOK, *new(V), false
}

func (m *OFHTMap[K, V]) deleteFrom(
	table *ofhtTable[K, V],
	key *K,
	h uint32,
	needValue bool,
) (ofhtStoreStatus, V, bool) {
	// var spins int
	start := ofhtStart(h, table.mask)
	limit := table.probeLimit
	for probe := uintptr(0); probe < limit; probe++ {
		slot := table.slots.At((start + probe) & table.mask)
		ctrl := slot.ctrl.Load()
		if ctrl&ofhtFrozen != 0 {
			return ofhtStoreFrozen, *new(V), false
		}
		state := ofhtCtrlState(ctrl)
		if state == ofhtStateFull {
			if ofhtCtrlH2(ctrl) != h {
				continue
			}
			k := slot.key.ReadUnfenced()
			ctrl2 := slot.ctrl.Load()
			if ctrl != ctrl2 {
				// delay(&spins)
				probe--
				continue
			}
			if k != *key {
				continue
			}
			busyCtrl := (ctrl &^ ofhtStateMask) | ofhtStateBusy
			if !slot.ctrl.CompareAndSwap(ctrl, busyCtrl) {
				probe--
				continue
			}

			var prev V
			if needValue {
				prev = slot.val.ReadUnfenced()
			}

			if !ofhtEnableSameKeyTombstoneReuse {
				slot.key.WriteUnfenced(*new(K))
			}
			slot.val.WriteUnfenced(*new(V))
			slot.ctrl.Store(ofhtCtrlDelete(busyCtrl))
			local := table.size.Add(ofhtCntTombstones, 1)
			if m.shrinkOn && table.mask >= m.minLen && probeShrinkSample(local, &table.size) {
				m.shrinkIfNeeded(table)
			}
			return ofhtStoreOK, prev, true
		} else if state == ofhtStateEmpty {
			return ofhtStoreOK, *new(V), false
		} else if state == ofhtStateBusy {
			// delay(&spins)
			probe--
			continue
		}
	}
	return ofhtStoreOK, *new(V), false
}

func (m *OFHTMap[K, V]) compareAndSwapIn(
	table *ofhtTable[K, V],
	key *K,
	old *V,
	newVal *V,
	h uint32,
) (ofhtStoreStatus, bool) {
	// var spins int
	start := ofhtStart(h, table.mask)
	limit := table.probeLimit
	for probe := uintptr(0); probe < limit; probe++ {
		slot := table.slots.At((start + probe) & table.mask)
		ctrl := slot.ctrl.Load()
		if ctrl&ofhtFrozen != 0 {
			return ofhtStoreFrozen, false
		}
		state := ofhtCtrlState(ctrl)
		if state == ofhtStateFull {
			if ofhtCtrlH2(ctrl) != h {
				continue
			}
			k := slot.key.ReadUnfenced()
			v := slot.val.ReadUnfenced()
			ctrl2 := slot.ctrl.Load()
			if ctrl != ctrl2 {
				// delay(&spins)
				probe--
				continue
			}
			if k != *key {
				continue
			}
			if !m.valEqual(noescape(unsafe.Pointer(&v)), noescape(unsafe.Pointer(old))) {
				return ofhtStoreOK, false
			}
			busyCtrl := (ctrl &^ ofhtStateMask) | ofhtStateBusy
			if !slot.ctrl.CompareAndSwap(ctrl, busyCtrl) {
				probe--
				continue
			}

			slot.val.WriteUnfenced(*newVal)
			slot.ctrl.Store(ofhtCtrlUpdate(busyCtrl))
			return ofhtStoreOK, true
		} else if state == ofhtStateEmpty {
			return ofhtStoreOK, false
		} else if state == ofhtStateBusy {
			// delay(&spins)
			probe--
			continue
		}
	}
	return ofhtStoreOK, false
}

func (m *OFHTMap[K, V]) compareAndDeleteIn(
	table *ofhtTable[K, V],
	key *K,
	old *V,
	h uint32,
) (ofhtStoreStatus, bool) {
	// var spins int
	start := ofhtStart(h, table.mask)
	limit := table.probeLimit
	for probe := uintptr(0); probe < limit; probe++ {
		slot := table.slots.At((start + probe) & table.mask)
		ctrl := slot.ctrl.Load()
		if ctrl&ofhtFrozen != 0 {
			return ofhtStoreFrozen, false
		}
		state := ofhtCtrlState(ctrl)
		if state == ofhtStateFull {
			if ofhtCtrlH2(ctrl) != h {
				continue
			}
			k := slot.key.ReadUnfenced()
			v := slot.val.ReadUnfenced()
			ctrl2 := slot.ctrl.Load()
			if ctrl != ctrl2 {
				// delay(&spins)
				probe--
				continue
			}
			if k != *key {
				continue
			}
			if !m.valEqual(noescape(unsafe.Pointer(&v)), noescape(unsafe.Pointer(old))) {
				return ofhtStoreOK, false
			}
			busyCtrl := (ctrl &^ ofhtStateMask) | ofhtStateBusy
			if !slot.ctrl.CompareAndSwap(ctrl, busyCtrl) {
				probe--
				continue
			}

			if !ofhtEnableSameKeyTombstoneReuse {
				slot.key.WriteUnfenced(*new(K))
			}
			slot.val.WriteUnfenced(*new(V))
			slot.ctrl.Store(ofhtCtrlDelete(busyCtrl))
			local := table.size.Add(ofhtCntTombstones, 1)
			if m.shrinkOn && table.mask >= m.minLen && probeShrinkSample(local, &table.size) {
				m.shrinkIfNeeded(table)
			}
			return ofhtStoreOK, true
		} else if state == ofhtStateEmpty {
			return ofhtStoreOK, false
		} else if state == ofhtStateBusy {
			// delay(&spins)
			probe--
			continue
		}
	}
	return ofhtStoreOK, false
}

func (m *OFHTMap[K, V]) shrinkIfNeeded(old *ofhtTable[K, V]) {
	if m.table.Load() != old {
		return
	}
	nextLen, empty := probeShrinkLen(old.mask+1, m.minLen, 1, &old.size,
		&old.allocating, ofhtCalcSlotLen, old.freezeAndCount)
	if nextLen != 0 {
		m.startResize(old, nextLen, empty)
	}
}

func (m *OFHTMap[K, V]) resizeIfNeeded(table *ofhtTable[K, V]) {
	if ofhtEnableStoreInGrow && table.allocating.Load() != 0 {
		return
	}
	occupied := int(table.size.Value(ofhtCntOccupied))
	if occupied >= table.growCap {
		m.tryResize(table, occupied)
	}
}

func (m *OFHTMap[K, V]) tryResize(old *ofhtTable[K, V], occupied int) *ofhtTable[K, V] {
	if table := m.table.Load(); table != old {
		return table
	}
	if old.allocating.Load() != 0 || !old.allocating.CompareAndSwap(0, probeAllocating) {
		if ofhtEnableStoreInGrow && occupied != probeLimitReached {
			return old
		}
		return m.helpResize(old)
	}

	current, tombstones := old.size.ValuePair(ofhtCntOccupied, ofhtCntTombstones)
	live := int(current - tombstones)
	aggressive := occupied == probeLimitReached || ofhtEnableAggressiveGrow && int(current)-occupied >= 2
	nextLen, empty := probeResizeLen(old.mask+1, m.minLen, live,
		aggressive, m.shrinkOn, ofhtCalcSlotLen, old.freezeAndCount, &old.allocating)
	// If one sample per P can fill the table to growCap, concurrent
	// bursts can exhaust it again almost immediately after compaction.
	// Grow one class even if most of the occupied slots are tombstones.
	if aggressive && int(current) >= old.growCap && old.stripeCap <= ofhtGrowCheckMask+1 {
		nextLen = max(nextLen, (old.mask+1)<<1)
	}
	return m.startResize(old, nextLen, empty)
}

func (m *OFHTMap[K, V]) startResize(old *ofhtTable[K, V], nextLen uintptr, empty bool) *ofhtTable[K, V] {
	next := newOFHTTable[K, V](nextLen)
	if empty {
		return publishProbeTable(&m.table, old, next)
	}
	old.nextTable.Store(next)
	return m.helpResizeInto(old, next)
}

func (m *OFHTMap[K, V]) helpResize(old *ofhtTable[K, V]) *ofhtTable[K, V] {
	current, next := waitForProbeResize(&m.table, &old.nextTable, old, &old.allocating)
	if next == nil {
		return current
	}
	return m.helpResizeInto(old, next)
}

// A busy writer owns the payload until it publishes its final state.
func (slot *ofhtSlot[K, V]) freeze() uint64 {
	for {
		ctrl := slot.ctrl.Load()
		if ctrl&ofhtFrozen != 0 {
			return ctrl
		}
		if ofhtCtrlState(ctrl) != ofhtStateBusy && slot.ctrl.CompareAndSwap(ctrl, ctrl|ofhtFrozen) {
			return ctrl
		}
	}
}

func (old *ofhtTable[K, V]) freezeAndCount() int {
	live := 0
	for i := range old.mask + 1 {
		if ofhtCtrlState(old.slots.At(i).freeze()) == ofhtStateFull {
			live++
		}
	}
	return live
}

func (m *OFHTMap[K, V]) helpResizeInto(old, next *ofhtTable[K, V]) *ofhtTable[K, V] {
	nextLen := next.mask + 1
	// Grow and same-size compaction freeze as they copy. A shrink
	// has already frozen every source to determine its exact size.
	for {
		chunk := old.copyIdx.Add(1) - 1
		if chunk >= old.chunks {
			return waitForTableChange(&m.table, old, true)
		}
		copyMaxProbe := uintptr(0)
		start := uintptr(chunk) * old.chunkSz
		end := start + old.chunkSz
		copied := uintptr(0)
		for i := start; i < end; i++ {
			slot := old.slots.At(i)
			ctrl := slot.freeze()
			if ofhtCtrlState(ctrl) != ofhtStateFull {
				continue
			}
			k := slot.key.ReadUnfenced()
			v := slot.val.ReadUnfenced()
			h := ofhtCtrlH2(ctrl)
			// Until publication other copiers only inspect ctrl. A lost
			// CAS means the slot is taken for good, so advance the probe.
			destStart := ofhtStart(h, next.mask)
			fullCtrl := ofhtCtrlInsert(0, h)
			probe := uintptr(0)
			for ; probe < nextLen; probe++ {
				destSlot := next.slots.At((destStart + probe) & next.mask)
				if destSlot.ctrl.Load() != 0 || !destSlot.ctrl.CompareAndSwap(0, fullCtrl) {
					continue
				}
				destSlot.key.WriteUnfenced(k)
				destSlot.val.WriteUnfenced(v)
				break
			}
			if probe >= nextLen {
				panicOFHTGrowExceededMaxProbeThreshold()
			}
			if probe > copyMaxProbe {
				copyMaxProbe = probe
			}
			copied++
		}
		if copied != 0 {
			next.size.Add(ofhtCntOccupied, copied)
		}
		recordMaxProbe(&next.copyMaxProbe, copyMaxProbe)
		if old.copyDone.Add(1) == old.chunks {
			next.probeLimit = copiedProbeLimit(next.mask+1, next.copyMaxProbe.Load())
			return publishProbeTable(&m.table, old, next)
		}
	}
}

func newOFHTTable[K comparable, V any](slotLen uintptr) *ofhtTable[K, V] {
	slotLen = nextPowOf2(max(slotLen, ofhtMinSlots))
	probeLimit := min(slotLen, calcProbeLimit(slotLen))
	growCap := int(float64(slotLen) * ofhtLoadFactor)
	cpus := maxProcs()
	chunks, chunkSz := probeResizeChunks(slotLen, cpus, minSlotsPerChunk)
	activeSizeSlots := cpus
	table := &ofhtTable[K, V]{
		slots:      makeUnsafeSlice[ofhtSlot[K, V]](slotLen),
		mask:       slotLen - 1,
		probeLimit: probeLimit,
		stripeCap:  (growCap + int(activeSizeSlots) - 1) / int(activeSizeSlots),
		growCap:    growCap,
		size:       NewPooledLocalCounterN(ofhtCntTombstones + 1),
		chunks:     chunks,
		chunkSz:    chunkSz,
	}
	return table
}

//go:nosplit
func ofhtCalcSlotLen(capacity int) uintptr {
	if capacity <= 0 {
		return ofhtMinSlots
	}
	const invLoadFactor = 1 / ofhtLoadFactor
	need := uintptr(float64(capacity+1) * invLoadFactor)
	return nextPowOf2(max(need, ofhtMinSlots))
}

//go:nosplit
func ofhtStart(h1v uint32, mask uintptr) uintptr {
	return uintptr(h1v) & mask
}

//go:nosplit
func ofhtCtrlState(ctrl uint64) uint64 {
	return ctrl & ofhtStateMask
}

//go:nosplit
func ofhtCtrlH2(ctrl uint64) uint32 {
	return uint32(ctrl >> ofhtH2Shift)
}

//go:nosplit
func ofhtCtrlInsert(busyCtrl uint64, h2v uint32) uint64 {
	c := (busyCtrl &^ ofhtStateMask) | ofhtStateFull
	c = (c &^ (ofhtH2Mask << ofhtH2Shift)) | (uint64(h2v) << ofhtH2Shift)
	return c + ofhtVersionInc
}

// ofhtCtrlUpdate increments the version number and transitions from BUSY to FULL.
// Since version is at the top bits, addition naturally drops overflow without
// corrupting lower flags.
//
//go:nosplit
func ofhtCtrlUpdate(busyCtrl uint64) uint64 {
	return (busyCtrl + ofhtVersionInc) ^ (ofhtStateBusy ^ ofhtStateFull)
}

//go:nosplit
func ofhtCtrlDelete(busyCtrl uint64) uint64 {
	return (busyCtrl + ofhtVersionInc) ^ (ofhtStateBusy ^ ofhtStateDeleted)
}

//go:nosplit
func ofhtIntHash(x uintptr) uint32 {
	if bitSize == 32 {
		return uint32(x) * uint32(0x9e3779b9)
	}
	return uint32((uint64(x) * uint64(0x9e3779b97f4a7c15)) >> 32)
}

//go:noinline
func panicOFHTValueNotComparable() {
	panic("cc: value is not comparable; use WithValueEqual")
}

//go:noinline
func panicOFHTGrowExceededMaxProbeThreshold() {
	panic("cc: OFHTMap grow exceeded max probe threshold")
}
