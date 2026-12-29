//go:build !race && (amd64 || arm64)

package cc

import (
	"math/bits"
	"math/rand/v2"
	"runtime"
	"sync/atomic"
	"unsafe"

	"github.com/llxisdsh/cc/internal/asm"
)

const (
	// dwhtEnableIntKey enables specialized fast path optimizations for integer keys.
	dwhtEnableIntKey = true
	// dwhtEnableDedupVal enables deduplication checks for identical values.
	dwhtEnableDedupVal = true
	// dwhtEnableAggressiveGrow doubles resize slack when table allocation observes
	// concurrent inserts after the resize trigger.
	dwhtEnableAggressiveGrow = true
	// dwhtEnableStoreInGrow lets a completed insert skip helping an
	// ongoing resize. A writer blocked by a full probe window must help.
	dwhtEnableStoreInGrow = true
	// dwhtEnableSameKeyTombstoneReuse lets a Store revive a tombstone left by
	// the same key. Deletes only need a fresh key-only entry when the value
	// has pointers that must be released before compaction.
	//
	// Do not add a V6-style terminal tombstone reuse switch here without fresh
	// proof and benchmarks. In a serial probe, reaching Empty can prove that an
	// earlier Deleted slot is reusable. In DWHT's per-slot DWCAS protocol, the
	// earlier tombstone and the later empty slot are not covered by one bucket
	// snapshot; reusing the tombstone would need a second validation pass over
	// the probe chain to avoid racing with a concurrent insert of the same key.
	// That validation adds retry and cache traffic, while resize compaction
	// already removes tombstones in the common recovery path.
	dwhtEnableSameKeyTombstoneReuse = true
)

const (
	// dwhtMinSlots is the minimum number of slots in a table.
	dwhtMinSlots = 128
	// dwhtLoadFactor must be a multiple of 1/8, such as 0.5, 0.625, 0.75, 0.875, etc.
	dwhtLoadFactor = 0.625
	// dwhtGrowCheckMask is used as a bitwise AND mask to sample the local size counter.
	// This reduces the overhead of checking the global size on every insertion.
	// It MUST be strictly smaller than the initial grow threshold.
	// If this mask is too large, the table could fill up
	// or hit the probe threshold before sampling the global size in highly
	// concurrent cold starts.
	dwhtGrowCheckMask = dwhtMinSlots/8 - 1
)

// DWHTMap is an experimental double-word-CAS hash table.
//
// It uses open addressing with linear probing. Each table slot is two machine
// words: a control word and an entry pointer. The control word contains the
// slot state, a 32-bit hash fragment, a version counter, and a frozen bit
// used during resize.
//
// Concurrency model:
//   - Loads read the control word and entry pointer directly from the current
//     table. A full slot points to an immutable key/value entry.
//   - Writes publish slot changes with DWCAS, atomically replacing both the
//     control word and entry pointer. Updates allocate a new immutable entry
//     and swap the slot to point at it.
//   - Resize freezes old slots before copying their entry pointers. Only
//     the last copier publishes the new table. Shrinking also requires a
//     count of live entries after freezing all slots.
//   - Deleted slots remain tombstones. With same-key tombstone reuse enabled,
//     only the original key may revive its tombstone. Reusing one for a
//     different key could hide an equal key later in the probe sequence.
//     Tombstones count as occupied until compaction. If [WithAutoShrink] is
//     enabled, deletions and compaction during insertion may shrink a sparse table.
//   - Probing is bounded by a per-table probeLimit. Exhausting it triggers a
//     resize, and the published next-table limit is derived from the largest
//     probe distance observed during copy.
//
// Compared with [OFHTMap], DWHTMap pays one heap object per live entry
// and publishes key/value changes with a single double-word CAS.
//
// DWHTMap is zero-value ready.
// This implementation is built only for !race amd64/arm64 targets with DWCAS
// support; other builds expose DWHTMap as an alias of [Map].
type DWHTMap[K comparable, V any] struct {
	_              noCopy
	table          atomic.Pointer[dwhtTable[K, V]]
	initState      atomic.Uint32
	intKey         bool
	canDedup       bool
	valHasPointers bool
	shrinkOn       bool
	seed           uintptr
	keyHash        HashFunc
	valEqual       EqualFunc
	minLen         uintptr
}

// Keep slot lookup and size counter addressing in the first eight words.
// Resize helpers update copyIdx and copyDone farther down the header.
type dwhtTable[K comparable, V any] struct {
	slotsBase    unsafe.Pointer
	mask         uintptr
	probeLimit   uintptr
	nextTable    atomic.Pointer[dwhtTable[K, V]]
	stripeCap    int
	size         PooledLocalCounterN
	growCap      int
	chunkSz      uintptr
	chunks       uint32
	allocating   atomic.Uint32  // 0 idle, 1 resize claimed, 2 waiter seen
	copyIdx      atomic.Uint32  // Next source chunk to claim
	copyDone     atomic.Uint32  // Completed source chunks
	copyMaxProbe atomic.Uintptr // Longest probe while copying into this table
	slotsRaw     unsafe.Pointer // keeps the typed backing array alive for GC
}

type dwhtEntry[K comparable, V any] struct {
	key K
	val V
}

type dwhtSlotRaw struct {
	ctrl  uint64
	entry unsafe.Pointer
}

// DWCAS requires the two-word slot view to be 16-byte aligned. Go only
// guarantees pointer alignment for slice elements, so allocation tries both
// field orders and caches the one that is aligned for each power-of-two size.
type dwhtSlotRawRot8 struct {
	entry unsafe.Pointer
	ctrl  uint64
}

type dwhtSlotView struct {
	ctrl  uint64
	entry unsafe.Pointer
}

// A delete can replace the entry between the ctrl and pointer loads.
// Retry if we might have read a key-only tombstone. Pointer-free values
// keep the original immutable entry, and only the same key can revive it.
func (slot *dwhtSlotView) fullEntry(ctrl uint64, valHasPointers bool) unsafe.Pointer {
	entry := atomic.LoadPointer(&slot.entry)
	if valHasPointers && atomic.LoadUint64(&slot.ctrl) != ctrl {
		return nil
	}
	return entry
}

const dwhtSlotBytes = unsafe.Sizeof(dwhtSlotView{})

var (
	_ [16 - dwhtSlotBytes]byte
	_ [dwhtSlotBytes - 16]byte
)

const (
	dwhtSlotLayoutUnknown uint32 = iota
	dwhtSlotLayoutRaw
	dwhtSlotLayoutRot8
)

var dwhtSlotLayoutHints [bitSize]atomic.Uint32

//go:nosplit
func (t *dwhtTable[K, V]) slot(i uintptr) *dwhtSlotView {
	return (*dwhtSlotView)(unsafe.Add(t.slotsBase, i*dwhtSlotBytes))
}

const (
	dwhtStateMask    = uint64(0x3)
	dwhtStateEmpty   = uint64(0)
	dwhtStateFull    = uint64(1)
	dwhtStateDeleted = uint64(2)

	dwhtH2Shift = 2
	dwhtH2Mask  = uint64(0xFFFFFFFF)

	// ctrl layout:
	// ┌────────────────────────┬──────┬──────────────────────────┬────────┐
	// │   version (29 bits)    │frozen│ hash fragment (32 bits)  │ state  │
	// │       bits 63-35       │bit 34│        bits 33-2         │bits 1-0│
	// └────────────────────────┴──────┴──────────────────────────┴────────┘
	// The version is part of the DWCAS expected ctrl word, so stale CAS
	// attempts are rejected after a delete/revive/update cycle unless the
	// per-slot version wraps back to the same value.
	// Placing the version at the absolute highest bits allows natural uint64
	// arithmetic overflow without corrupting the frozen bit or other flags.
	dwhtFrozen       = uint64(1) << 34
	dwhtVersionShift = 35
	dwhtVersionInc   = uint64(1) << dwhtVersionShift
)

type dwhtStoreStatus uint8

const (
	dwhtStoreOK dwhtStoreStatus = iota
	dwhtStoreFrozen
	dwhtStoreFull
)

const (
	// occupied tracks physical slots that are no longer Empty.
	dwhtCntOccupied   = probeOccupied
	dwhtCntTombstones = probeTombstones
)

// NewDWHTMap creates an experimental DWHT-style map.
func NewDWHTMap[K comparable, V any](options ...func(*MapConfig)) *DWHTMap[K, V] {
	var cfg MapConfig
	for _, o := range options {
		o(noEscape(&cfg))
	}
	m := &DWHTMap[K, V]{}
	m.init(noEscape(&cfg))
	return m
}

func (m *DWHTMap[K, V]) init(cfg *MapConfig) {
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
	m.valHasPointers = iTypeOf((map[K]V)(nil)).MapType().Elem.PtrBytes != 0
	m.shrinkOn = cfg.autoShrink

	m.seed = uintptr(rand.Uint64())
	m.minLen = dwhtCalcSlotLen(cfg.capacity)
	m.table.Store(newDWHTTable[K, V](m.minLen))
}

// Load returns the value for key and true if present.
// Otherwise, it returns the zero value of V and false.
func (m *DWHTMap[K, V]) Load(key K) (value V, ok bool) {
	table := m.table.Load()
	if table == nil {
		return *new(V), false
	}
	// Inline hashKey()
	var h uint32
	if dwhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = dwhtIntHash(hash)
	} else {
		hash := m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h = uint32(hash ^ (hash >> 32))
	}
	start := dwhtStart(h, table.mask)
	limit := table.probeLimit
	for probe := uintptr(0); probe < limit; probe++ {
		slot := table.slot((start + probe) & table.mask)
		ctrl := atomic.LoadUint64(&slot.ctrl)
		state := dwhtCtrlState(ctrl)
		if state == dwhtStateFull {
			if dwhtCtrlH2(ctrl) != h {
				continue
			}
			entryPtr := slot.fullEntry(ctrl, m.valHasPointers)
			if entryPtr == nil {
				probe--
				continue
			}
			entry := (*dwhtEntry[K, V])(entryPtr)
			if entry.key == key {
				return entry.val, true
			}
		} else if state == dwhtStateEmpty {
			return *new(V), false
		}
	}
	return *new(V), false
}

// Store sets the value for key.
//
// Note: Store and other writes preserve the original key on update.
// If +0 matches a stored -0, Range still yields -0. Reinserting after
// deletion uses the new key.
func (m *DWHTMap[K, V]) Store(key K, value V) {
	table := m.table.Load()
	if table == nil {
		table = m.slowInit()
	}
	// Inline hashKey()
	var h uint32
	if dwhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = dwhtIntHash(hash)
	} else {
		hash := m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h = uint32(hash ^ (hash >> 32))
	}
	for {
		status, _, _ := m.storeInto(table, &key, &value, h, false)
		switch status {
		case dwhtStoreOK:
			return
		case dwhtStoreFrozen:
			table = m.helpResize(table)
		case dwhtStoreFull:
			table = m.tryResize(table, probeLimitReached)
		}
	}
}

// LoadOrStore returns the existing value for key, if any. Otherwise, it
// stores and returns value. The loaded result reports whether key was present.
func (m *DWHTMap[K, V]) LoadOrStore(key K, value V) (actual V, loaded bool) {
	table := m.table.Load()
	if table == nil {
		table = m.slowInit()
	}
	// Inline hashKey()
	var h uint32
	if dwhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = dwhtIntHash(hash)
	} else {
		hash := m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h = uint32(hash ^ (hash >> 32))
	}
	for {
		status, actual, loaded := m.storeInto(table, &key, &value, h, true)
		switch status {
		case dwhtStoreOK:
			return actual, loaded
		case dwhtStoreFrozen:
			table = m.helpResize(table)
		case dwhtStoreFull:
			table = m.tryResize(table, probeLimitReached)
		}
	}
}

// LoadAndUpdate replaces the value for key if present. It returns the
// previous value and reports whether key was present.
func (m *DWHTMap[K, V]) LoadAndUpdate(key K, value V) (previous V, loaded bool) {
	table := m.table.Load()
	if table == nil {
		return *new(V), false
	}
	// Inline hashKey()
	var h uint32
	if dwhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = dwhtIntHash(hash)
	} else {
		hash := m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h = uint32(hash ^ (hash >> 32))
	}
	for {
		status, prev, loaded := m.loadAndUpdateIn(table, &key, &value, h)
		switch status {
		case dwhtStoreOK:
			return prev, loaded
		case dwhtStoreFrozen:
			table = m.helpResize(table)
		case dwhtStoreFull:
			return *new(V), false
		}
	}
}

// Delete removes key from the map if present.
func (m *DWHTMap[K, V]) Delete(key K) {
	table := m.table.Load()
	if table == nil {
		return
	}
	// Inline hashKey()
	var h uint32
	if dwhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = dwhtIntHash(hash)
	} else {
		hash := m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h = uint32(hash ^ (hash >> 32))
	}
	for {
		status, _, _ := m.deleteFrom(table, &key, h, false)
		switch status {
		case dwhtStoreOK:
			return
		case dwhtStoreFrozen:
			table = m.helpResize(table)
		case dwhtStoreFull:
			return
		}
	}
}

// LoadAndDelete removes key and returns its previous value, if any.
// The loaded result reports whether key was present.
func (m *DWHTMap[K, V]) LoadAndDelete(key K) (previous V, loaded bool) {
	table := m.table.Load()
	if table == nil {
		return *new(V), false
	}
	// Inline hashKey()
	var h uint32
	if dwhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = dwhtIntHash(hash)
	} else {
		hash := m.keyHash(noescape(unsafe.Pointer(&key)), m.seed)
		h = uint32(hash ^ (hash >> 32))
	}
	for {
		status, prev, loaded := m.deleteFrom(table, &key, h, true)
		switch status {
		case dwhtStoreOK:
			return prev, loaded
		case dwhtStoreFrozen:
			table = m.helpResize(table)
		case dwhtStoreFull:
			return *new(V), false
		}
	}
}

// CompareAndSwap atomically replaces the value for key with new if the
// current value matches old. It reports whether the swap succeeded.
func (m *DWHTMap[K, V]) CompareAndSwap(key K, old V, new V) bool {
	table := m.table.Load()
	if table == nil {
		return false
	}
	if !m.canDedup {
		if m.valEqual == nil {
			panicDWHTValueNotComparable()
		}
		_ = m.valEqual(noescape(unsafe.Pointer(&old)), noescape(unsafe.Pointer(&old)))
	}
	// Inline hashKey()
	var h uint32
	if dwhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = dwhtIntHash(hash)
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
		case dwhtStoreOK:
			return swapped
		case dwhtStoreFrozen:
			table = m.helpResize(table)
		case dwhtStoreFull:
			return false
		}
	}
}

// CompareAndDelete atomically removes key if its value matches old.
// It reports whether the deletion succeeded.
func (m *DWHTMap[K, V]) CompareAndDelete(key K, old V) bool {
	table := m.table.Load()
	if table == nil {
		return false
	}
	if !m.canDedup {
		if m.valEqual == nil {
			panicDWHTValueNotComparable()
		}
		_ = m.valEqual(noescape(unsafe.Pointer(&old)), noescape(unsafe.Pointer(&old)))
	}
	// Inline hashKey()
	var h uint32
	if dwhtEnableIntKey && m.intKey {
		hash := intHash[K](noescape(unsafe.Pointer(&key)))
		h = dwhtIntHash(hash)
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
		case dwhtStoreOK:
			return deleted
		case dwhtStoreFrozen:
			table = m.helpResize(table)
		case dwhtStoreFull:
			return false
		}
	}
}

// Range calls yield for each key-value pair until yield returns false.
//
// Note: Range scans the table it starts with. It does not help with a
// concurrent resize and may miss entries inserted into the new table.
func (m *DWHTMap[K, V]) Range(yield func(K, V) bool) {
	table := m.table.Load()
	if table == nil {
		return
	}
	// Keep the value-type check outside the scan loop. With reuse on,
	// a pointer-free tombstone never clears the entry pointer.
	if m.valHasPointers || !dwhtEnableSameKeyTombstoneReuse {
		m.rangeChecked(table, yield)
		return
	}
	for i := range table.mask + 1 {
		slot := table.slot(i)
		ctrl := atomic.LoadUint64(&slot.ctrl)
		if dwhtCtrlState(ctrl) != dwhtStateFull {
			continue
		}
		entryPtr := atomic.LoadPointer(&slot.entry)
		entry := (*dwhtEntry[K, V])(entryPtr)
		if !yield(entry.key, entry.val) {
			return
		}
	}
}

func (m *DWHTMap[K, V]) rangeChecked(table *dwhtTable[K, V], yield func(K, V) bool) {
	for i := range table.mask + 1 {
		slot := table.slot(i)
	retrySlot:
		ctrl := atomic.LoadUint64(&slot.ctrl)
		if dwhtCtrlState(ctrl) != dwhtStateFull {
			continue
		}
		entryPtr := atomic.LoadPointer(&slot.entry)
		// A delete that clears or replaces the entry also changes ctrl.
		if atomic.LoadUint64(&slot.ctrl) != ctrl {
			goto retrySlot
		}
		entry := (*dwhtEntry[K, V])(entryPtr)
		if !yield(entry.key, entry.val) {
			return
		}
	}
}

// All returns an iterator over the key-value pairs visited by [DWHTMap.Range].
//
//go:nosplit
func (m *DWHTMap[K, V]) All() func(yield func(K, V) bool) {
	return m.Range
}

// Size returns the approximate number of entries in the map.
func (m *DWHTMap[K, V]) Size() int {
	table := m.table.Load()
	if table == nil {
		return 0
	}
	return probeSize(&table.size)
}

// Clear removes all entries from the map.
func (m *DWHTMap[K, V]) Clear() {
	table := m.table.Load()
	if table == nil {
		return
	}
	m.table.Store(newDWHTTable[K, V](m.minLen))
}

//go:noinline
func (m *DWHTMap[K, V]) slowInit() *dwhtTable[K, V] {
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

func (m *DWHTMap[K, V]) storeInto(
	table *dwhtTable[K, V],
	key *K,
	val *V,
	h uint32,
	onlyIfAbsent bool,
) (dwhtStoreStatus, V, bool) {
	var newEntry *dwhtEntry[K, V]
	start := dwhtStart(h, table.mask)
	limit := table.probeLimit
	for probe := uintptr(0); probe < limit; probe++ {
		slot := table.slot((start + probe) & table.mask)
		ctrl := atomic.LoadUint64(&slot.ctrl)
		if ctrl&dwhtFrozen != 0 {
			return dwhtStoreFrozen, *new(V), false
		}
		state := dwhtCtrlState(ctrl)
		if state == dwhtStateFull {
			if dwhtCtrlH2(ctrl) != h {
				continue
			}
			entry := slot.fullEntry(ctrl, m.valHasPointers)
			if entry == nil {
				probe--
				continue
			}
			e := (*dwhtEntry[K, V])(entry)
			if e.key != *key {
				continue
			}
			if onlyIfAbsent {
				return dwhtStoreOK, e.val, true
			}
			if dwhtEnableDedupVal {
				if m.canDedup && m.valEqual(noescape(unsafe.Pointer(&e.val)), noescape(unsafe.Pointer(val))) {
					return dwhtStoreOK, e.val, true
				}
			}

			if newEntry == nil {
				newEntry = &dwhtEntry[K, V]{key: e.key, val: *val}
			} else {
				newEntry.key = e.key
			}
			newCtrl := dwhtCtrlUpdate(ctrl)
			if !asm.DWCAS(unsafe.Pointer(slot), ctrl, entry, newCtrl, unsafe.Pointer(newEntry)) {
				probe--
				continue
			}
			return dwhtStoreOK, *val, true
		} else if state == dwhtStateDeleted {
			if !dwhtEnableSameKeyTombstoneReuse {
				continue
			}
			// Only the same key may revive its own tombstone. Reusing an
			// arbitrary Deleted slot is unsafe: another goroutine may have
			// inserted the same key earlier in the probe sequence meanwhile.
			if dwhtCtrlH2(ctrl) != h {
				continue
			}
			entry := atomic.LoadPointer(&slot.entry)
			if entry == nil {
				continue
			}
			e := (*dwhtEntry[K, V])(entry)
			if e.key != *key {
				continue
			}
			if newEntry == nil {
				newEntry = &dwhtEntry[K, V]{key: *key, val: *val}
			} else {
				newEntry.key = *key
			}
			newCtrl := dwhtCtrlInsert(ctrl, h)
			if !asm.DWCAS(unsafe.Pointer(slot), ctrl, entry, newCtrl, unsafe.Pointer(newEntry)) {
				probe--
				continue
			}
			table.size.Add(dwhtCntTombstones, ^uintptr(0))
			return dwhtStoreOK, *val, false
		} else if state == dwhtStateEmpty {
			entry := atomic.LoadPointer(&slot.entry)
			if newEntry == nil {
				newEntry = &dwhtEntry[K, V]{key: *key, val: *val}
			} else {
				newEntry.key = *key
			}
			newCtrl := dwhtCtrlInsert(ctrl, h)
			if !asm.DWCAS(unsafe.Pointer(slot), ctrl, entry, newCtrl, unsafe.Pointer(newEntry)) {
				probe--
				continue
			}
			// Tombstones already count as occupied. Sample the shard
			// updated by Add. A later Get could use a different P.
			local := table.size.Add(dwhtCntOccupied, 1)
			if local&dwhtGrowCheckMask == 0 && int(local) >= table.stripeCap {
				m.resizeIfNeeded(table)
			}
			return dwhtStoreOK, *val, false
		}
	}
	return dwhtStoreFull, *new(V), false
}

func (m *DWHTMap[K, V]) loadAndUpdateIn(
	table *dwhtTable[K, V],
	key *K,
	val *V,
	h uint32,
) (dwhtStoreStatus, V, bool) {
	var newEntry *dwhtEntry[K, V]
	start := dwhtStart(h, table.mask)
	limit := table.probeLimit
	for probe := uintptr(0); probe < limit; probe++ {
		slot := table.slot((start + probe) & table.mask)
		ctrl := atomic.LoadUint64(&slot.ctrl)
		if ctrl&dwhtFrozen != 0 {
			return dwhtStoreFrozen, *new(V), false
		}
		state := dwhtCtrlState(ctrl)
		if state == dwhtStateFull {
			if dwhtCtrlH2(ctrl) != h {
				continue
			}
			entry := slot.fullEntry(ctrl, m.valHasPointers)
			if entry == nil {
				probe--
				continue
			}
			e := (*dwhtEntry[K, V])(entry)
			if e.key != *key {
				continue
			}
			if dwhtEnableDedupVal {
				if m.canDedup && m.valEqual(noescape(unsafe.Pointer(&e.val)), noescape(unsafe.Pointer(val))) {
					return dwhtStoreOK, e.val, true
				}
			}
			if newEntry == nil {
				newEntry = &dwhtEntry[K, V]{key: e.key, val: *val}
			} else {
				newEntry.key = e.key
			}
			newCtrl := dwhtCtrlUpdate(ctrl)
			if !asm.DWCAS(unsafe.Pointer(slot), ctrl, entry, newCtrl, unsafe.Pointer(newEntry)) {
				probe--
				continue
			}
			return dwhtStoreOK, e.val, true
		} else if state == dwhtStateEmpty {
			return dwhtStoreOK, *new(V), false
		}
	}
	return dwhtStoreOK, *new(V), false
}

// Readers may still hold e after deletion, so it must remain immutable.
// Keep the key for revival. A pointer-bearing value needs a fresh key-only
// tombstone so the slot releases the value's references.
func (m *DWHTMap[K, V]) tombstoneEntry(e *dwhtEntry[K, V]) unsafe.Pointer {
	if !dwhtEnableSameKeyTombstoneReuse {
		return nil
	}
	if m.valHasPointers {
		return unsafe.Pointer(&dwhtEntry[K, V]{key: e.key})
	}
	return unsafe.Pointer(e)
}

func (m *DWHTMap[K, V]) deleteFrom(
	table *dwhtTable[K, V],
	key *K,
	h uint32,
	needValue bool,
) (dwhtStoreStatus, V, bool) {
	start := dwhtStart(h, table.mask)
	limit := table.probeLimit
	for probe := uintptr(0); probe < limit; probe++ {
		slot := table.slot((start + probe) & table.mask)
		ctrl := atomic.LoadUint64(&slot.ctrl)
		if ctrl&dwhtFrozen != 0 {
			return dwhtStoreFrozen, *new(V), false
		}
		state := dwhtCtrlState(ctrl)
		if state == dwhtStateFull {
			if dwhtCtrlH2(ctrl) != h {
				continue
			}
			entry := slot.fullEntry(ctrl, m.valHasPointers)
			if entry == nil {
				probe--
				continue
			}
			e := (*dwhtEntry[K, V])(entry)
			if e.key != *key {
				continue
			}

			newCtrl := dwhtCtrlDelete(ctrl)
			var prev V
			if needValue {
				prev = e.val
			}
			deletedEntry := m.tombstoneEntry(e)
			if !asm.DWCAS(unsafe.Pointer(slot), ctrl, entry, newCtrl, deletedEntry) {
				probe--
				continue
			}

			local := table.size.Add(dwhtCntTombstones, 1)
			if m.shrinkOn && table.mask >= m.minLen && probeShrinkSample(local, &table.size) {
				m.shrinkIfNeeded(table)
			}
			return dwhtStoreOK, prev, true
		} else if state == dwhtStateEmpty {
			return dwhtStoreOK, *new(V), false
		}
	}
	return dwhtStoreOK, *new(V), false
}

func (m *DWHTMap[K, V]) compareAndSwapIn(
	table *dwhtTable[K, V],
	key *K,
	old *V,
	newVal *V,
	h uint32,
) (dwhtStoreStatus, bool) {
	var newEntry *dwhtEntry[K, V]
	start := dwhtStart(h, table.mask)
	limit := table.probeLimit
	for probe := uintptr(0); probe < limit; probe++ {
		slot := table.slot((start + probe) & table.mask)
		ctrl := atomic.LoadUint64(&slot.ctrl)
		if ctrl&dwhtFrozen != 0 {
			return dwhtStoreFrozen, false
		}
		state := dwhtCtrlState(ctrl)
		if state == dwhtStateFull {
			if dwhtCtrlH2(ctrl) != h {
				continue
			}
			entry := slot.fullEntry(ctrl, m.valHasPointers)
			if entry == nil {
				probe--
				continue
			}
			e := (*dwhtEntry[K, V])(entry)
			if e.key != *key {
				continue
			}
			if !m.valEqual(noescape(unsafe.Pointer(&e.val)), noescape(unsafe.Pointer(old))) {
				return dwhtStoreOK, false
			}

			if newEntry == nil {
				newEntry = &dwhtEntry[K, V]{key: e.key, val: *newVal}
			} else {
				newEntry.key = e.key
			}
			newCtrl := dwhtCtrlUpdate(ctrl)
			if !asm.DWCAS(unsafe.Pointer(slot), ctrl, entry, newCtrl, unsafe.Pointer(newEntry)) {
				probe--
				continue
			}
			return dwhtStoreOK, true
		} else if state == dwhtStateEmpty {
			return dwhtStoreOK, false
		}
	}
	return dwhtStoreOK, false
}

func (m *DWHTMap[K, V]) compareAndDeleteIn(
	table *dwhtTable[K, V],
	key *K,
	old *V,
	h uint32,
) (dwhtStoreStatus, bool) {
	start := dwhtStart(h, table.mask)
	limit := table.probeLimit
	for probe := uintptr(0); probe < limit; probe++ {
		slot := table.slot((start + probe) & table.mask)
		ctrl := atomic.LoadUint64(&slot.ctrl)
		if ctrl&dwhtFrozen != 0 {
			return dwhtStoreFrozen, false
		}
		state := dwhtCtrlState(ctrl)
		if state == dwhtStateFull {
			if dwhtCtrlH2(ctrl) != h {
				continue
			}
			entry := slot.fullEntry(ctrl, m.valHasPointers)
			if entry == nil {
				probe--
				continue
			}
			e := (*dwhtEntry[K, V])(entry)
			if e.key != *key {
				continue
			}
			if !m.valEqual(noescape(unsafe.Pointer(&e.val)), noescape(unsafe.Pointer(old))) {
				return dwhtStoreOK, false
			}

			newCtrl := dwhtCtrlDelete(ctrl)
			deletedEntry := m.tombstoneEntry(e)
			if !asm.DWCAS(unsafe.Pointer(slot), ctrl, entry, newCtrl, deletedEntry) {
				probe--
				continue
			}

			local := table.size.Add(dwhtCntTombstones, 1)
			if m.shrinkOn && table.mask >= m.minLen && probeShrinkSample(local, &table.size) {
				m.shrinkIfNeeded(table)
			}
			return dwhtStoreOK, true
		} else if state == dwhtStateEmpty {
			return dwhtStoreOK, false
		}
	}
	return dwhtStoreOK, false
}

func (m *DWHTMap[K, V]) shrinkIfNeeded(old *dwhtTable[K, V]) {
	if m.table.Load() != old {
		return
	}
	nextLen, empty := probeShrinkLen(old.mask+1, m.minLen, 1, &old.size,
		&old.allocating, dwhtCalcSlotLen, old.freezeAndCount)
	if nextLen != 0 {
		m.startResize(old, nextLen, empty)
	}
}

func (m *DWHTMap[K, V]) resizeIfNeeded(table *dwhtTable[K, V]) {
	if dwhtEnableStoreInGrow && table.allocating.Load() != 0 {
		return
	}
	occupied := int(table.size.Value(dwhtCntOccupied))
	if occupied >= table.growCap {
		m.tryResize(table, occupied)
	}
}

func (m *DWHTMap[K, V]) tryResize(old *dwhtTable[K, V], occupied int) *dwhtTable[K, V] {
	if table := m.table.Load(); table != old {
		return table
	}
	if old.allocating.Load() != 0 || !old.allocating.CompareAndSwap(0, probeAllocating) {
		if dwhtEnableStoreInGrow && occupied != probeLimitReached {
			return old
		}
		return m.helpResize(old)
	}

	current, tombstones := old.size.ValuePair(dwhtCntOccupied, dwhtCntTombstones)
	live := int(current - tombstones)
	aggressive := occupied == probeLimitReached || dwhtEnableAggressiveGrow && int(current)-occupied >= 2
	nextLen, empty := probeResizeLen(old.mask+1, m.minLen, live,
		aggressive, m.shrinkOn, dwhtCalcSlotLen, old.freezeAndCount, &old.allocating)
	// If one sample per P can fill the table to growCap, concurrent
	// bursts can exhaust it again almost immediately after compaction.
	// Grow one class even if most of the occupied slots are tombstones.
	if aggressive && int(current) >= old.growCap && old.stripeCap <= dwhtGrowCheckMask+1 {
		nextLen = max(nextLen, (old.mask+1)<<1)
	}
	return m.startResize(old, nextLen, empty)
}

func (m *DWHTMap[K, V]) startResize(old *dwhtTable[K, V], nextLen uintptr, empty bool) *dwhtTable[K, V] {
	next := newDWHTTable[K, V](nextLen)
	if empty {
		return publishProbeTable(&m.table, old, next)
	}
	old.nextTable.Store(next)
	return m.helpResizeInto(old, next)
}

func (m *DWHTMap[K, V]) helpResize(old *dwhtTable[K, V]) *dwhtTable[K, V] {
	current, next := waitForProbeResize(&m.table, &old.nextTable, old, &old.allocating)
	if next == nil {
		return current
	}
	return m.helpResizeInto(old, next)
}

// Freeze the control word before loading the entry. All writers include
// that word in their DWCAS, so none can change the pointer after this CAS.
func (slot *dwhtSlotView) freeze() uint64 {
	for {
		ctrl := atomic.LoadUint64(&slot.ctrl)
		if ctrl&dwhtFrozen != 0 || atomic.CompareAndSwapUint64(&slot.ctrl, ctrl, ctrl|dwhtFrozen) {
			return ctrl
		}
	}
}

func (old *dwhtTable[K, V]) freezeAndCount() int {
	live := 0
	for i := range old.mask + 1 {
		if dwhtCtrlState(old.slot(i).freeze()) == dwhtStateFull {
			live++
		}
	}
	return live
}

func (m *DWHTMap[K, V]) helpResizeInto(old, next *dwhtTable[K, V]) *dwhtTable[K, V] {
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
			slot := old.slot(i)
			ctrl := slot.freeze()
			if dwhtCtrlState(ctrl) != dwhtStateFull {
				continue
			}
			entryPtr := atomic.LoadPointer(&slot.entry)
			h := dwhtCtrlH2(ctrl)
			// Only copiers see next until every chunk is done. They only
			// inspect ctrl, so claim the empty slot with a single-word
			// CAS and let the ordinary pointer store run the write barrier.
			destStart := dwhtStart(h, next.mask)
			fullCtrl := dwhtCtrlInsert(0, h)
			probe := uintptr(0)
			for ; probe < nextLen; probe++ {
				destSlot := next.slot((destStart + probe) & next.mask)
				if atomic.LoadUint64(&destSlot.ctrl) != 0 ||
					!atomic.CompareAndSwapUint64(&destSlot.ctrl, 0, fullCtrl) {
					continue
				}
				destSlot.entry = entryPtr
				break
			}
			if probe >= nextLen {
				panicDWHTGrowExceededMaxProbeThreshold()
			}
			if probe > copyMaxProbe {
				copyMaxProbe = probe
			}
			copied++
		}
		if copied != 0 {
			next.size.Add(dwhtCntOccupied, copied)
		}
		recordMaxProbe(&next.copyMaxProbe, copyMaxProbe)
		if old.copyDone.Add(1) == old.chunks {
			next.probeLimit = copiedProbeLimit(next.mask+1, next.copyMaxProbe.Load())
			return publishProbeTable(&m.table, old, next)
		}
	}
}

func newDWHTTable[K comparable, V any](slotLen uintptr) *dwhtTable[K, V] {
	slotLen = nextPowOf2(max(slotLen, dwhtMinSlots))
	probeLimit := min(slotLen, calcProbeLimit(slotLen))
	base, raw := makeDWHTSlots(slotLen)
	growCap := int(float64(slotLen) * dwhtLoadFactor)
	cpus := maxProcs()
	chunks, chunkSz := probeResizeChunks(slotLen, cpus, minSlotsPerChunk)
	activeSizeSlots := cpus
	table := &dwhtTable[K, V]{
		slotsBase:  base,
		slotsRaw:   raw,
		mask:       slotLen - 1,
		probeLimit: probeLimit,
		stripeCap:  (growCap + int(activeSizeSlots) - 1) / int(activeSizeSlots),
		growCap:    growCap,
		size:       NewPooledLocalCounterN(dwhtCntTombstones + 1),
		chunks:     chunks,
		chunkSz:    chunkSz,
	}
	return table
}

func makeDWHTSlots(slotLen uintptr) (unsafe.Pointer, unsafe.Pointer) {
	hint := &dwhtSlotLayoutHints[bits.TrailingZeros(uint(slotLen))]
	triedRaw := false
	triedRot8 := false
	switch hint.Load() {
	case dwhtSlotLayoutRaw:
		triedRaw = true
		if base, raw, ok := makeDWHTRawSlots(slotLen); ok {
			return base, raw
		}
	case dwhtSlotLayoutRot8:
		triedRot8 = true
		if base, raw, ok := makeDWHTRot8Slots(slotLen); ok {
			return base, raw
		}
	}

	if !triedRaw {
		if base, raw, ok := makeDWHTRawSlots(slotLen); ok {
			hint.Store(dwhtSlotLayoutRaw)
			return base, raw
		}
	}
	if !triedRot8 {
		if base, raw, ok := makeDWHTRot8Slots(slotLen); ok {
			hint.Store(dwhtSlotLayoutRot8)
			return base, raw
		}
	}

	panicDWHTSlotStorageMisaligned()
	return nil, nil
}

func makeDWHTRawSlots(slotLen uintptr) (unsafe.Pointer, unsafe.Pointer, bool) {
	raw := make([]dwhtSlotRaw, int(slotLen))
	base := unsafe.Pointer(&raw[0].ctrl)
	if uintptr(base)&(dwhtSlotBytes-1) == 0 {
		return base, unsafe.Pointer(unsafe.SliceData(raw)), true
	}
	return nil, nil, false
}

func makeDWHTRot8Slots(slotLen uintptr) (unsafe.Pointer, unsafe.Pointer, bool) {
	rot := make([]dwhtSlotRawRot8, int(slotLen)+1)
	base := unsafe.Pointer(&rot[0].ctrl)
	if uintptr(base)&(dwhtSlotBytes-1) == 0 {
		return base, unsafe.Pointer(unsafe.SliceData(rot)), true
	}
	return nil, nil, false
}

//go:nosplit
func dwhtCalcSlotLen(capacity int) uintptr {
	if capacity <= 0 {
		return dwhtMinSlots
	}
	const invLoadFactor = 1 / dwhtLoadFactor
	need := uintptr(float64(capacity+1) * invLoadFactor)
	return nextPowOf2(max(need, dwhtMinSlots))
}

//go:nosplit
func dwhtStart(h1v uint32, mask uintptr) uintptr {
	return uintptr(h1v) & mask
}

//go:nosplit
func dwhtCtrlState(ctrl uint64) uint64 {
	return ctrl & dwhtStateMask
}

//go:nosplit
func dwhtCtrlH2(ctrl uint64) uint32 {
	return uint32(ctrl >> dwhtH2Shift)
}

//go:nosplit
func dwhtCtrlInsert(ctrl uint64, h2v uint32) uint64 {
	c := (ctrl &^ dwhtStateMask) | dwhtStateFull
	c = (c &^ (dwhtH2Mask << dwhtH2Shift)) | (uint64(h2v) << dwhtH2Shift)
	return c + dwhtVersionInc
}

// dwhtCtrlUpdate increments the version number.
// Since version is at the top bits, addition naturally drops overflow without
// corrupting lower flags. ctrl already has FULL state, so we just add versionInc.
//
//go:nosplit
func dwhtCtrlUpdate(ctrl uint64) uint64 {
	return ctrl + dwhtVersionInc
}

//go:nosplit
func dwhtCtrlDelete(ctrl uint64) uint64 {
	return (ctrl + dwhtVersionInc) ^ (dwhtStateFull ^ dwhtStateDeleted)
}

//go:nosplit
func dwhtIntHash(x uintptr) uint32 {
	if bitSize == 32 {
		return uint32(x) * uint32(0x9e3779b9)
	}
	return uint32((uint64(x) * uint64(0x9e3779b97f4a7c15)) >> 32)
}

//go:noinline
func panicDWHTValueNotComparable() {
	panic("cc: value is not comparable; use WithValueEqual")
}

//go:noinline
func panicDWHTGrowExceededMaxProbeThreshold() {
	panic("cc: DWHTMap grow exceeded max probe threshold")
}

//go:noinline
func panicDWHTSlotStorageMisaligned() {
	panic("cc: DWHTMap slot storage is not 16-byte aligned")
}
