//go:build !race

package cc

import (
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func TestOFHTTableLayout(t *testing.T) {
	var table ofhtTable[int, int]
	checkProbeTableLayout(t, unsafe.Sizeof(table), 12, unsafe.Offsetof(table.nextTable),
		unsafe.Offsetof(table.size)+unsafe.Offsetof(table.size.mask), unsafe.Offsetof(table.copyIdx))
}

func TestOFHTMapBasic(t *testing.T) {
	m := NewOFHTMap[string, int](WithCapacity(2))

	if _, ok := m.Load("missing"); ok {
		t.Fatal("unexpected value for missing key")
	}

	m.Store("a", 1)
	m.Store("b", 2)
	m.Store("a", 3)

	if got, ok := m.Load("a"); !ok || got != 3 {
		t.Fatalf("Load(a)=(%d,%v), want (3,true)", got, ok)
	}

	if got, loaded := m.LoadOrStore("a", 4); !loaded || got != 3 {
		t.Fatalf("LoadOrStore existing=(%d,%v), want (3,true)", got, loaded)
	}
	if got, loaded := m.LoadOrStore("c", 5); loaded || got != 5 {
		t.Fatalf("LoadOrStore new=(%d,%v), want (5,false)", got, loaded)
	}

	if prev, loaded := m.LoadAndUpdate("a", 6); !loaded || prev != 3 {
		t.Fatalf("LoadAndUpdate(a)=(%d,%v), want (3,true)", prev, loaded)
	}
	if got, ok := m.Load("a"); !ok || got != 6 {
		t.Fatalf("Load(a) after LoadAndUpdate=(%d,%v), want (6,true)", got, ok)
	}
	if prev, loaded := m.LoadAndUpdate("missing", 9); loaded || prev != 0 {
		t.Fatalf("LoadAndUpdate(missing)=(%d,%v), want (0,false)", prev, loaded)
	}
	if _, ok := m.Load("missing"); ok {
		t.Fatal("LoadAndUpdate inserted missing key")
	}

	if !m.CompareAndSwap("a", 6, 7) {
		t.Fatal("CompareAndSwap should succeed")
	}
	if m.CompareAndSwap("a", 6, 8) {
		t.Fatal("CompareAndSwap should fail with stale value")
	}
	if got, ok := m.Load("a"); !ok || got != 7 {
		t.Fatalf("Load(a) after CAS=(%d,%v), want (7,true)", got, ok)
	}

	if m.CompareAndDelete("a", 6) {
		t.Fatal("CompareAndDelete should fail with stale value")
	}
	if !m.CompareAndDelete("a", 7) {
		t.Fatal("CompareAndDelete should succeed")
	}
	if _, ok := m.Load("a"); ok {
		t.Fatal("deleted key is still present")
	}

	m.Store("d", 10)
	if prev, loaded := m.LoadAndDelete("d"); !loaded || prev != 10 {
		t.Fatalf("LoadAndDelete(d)=(%d,%v), want (10,true)", prev, loaded)
	}
	if _, loaded := m.LoadAndDelete("d"); loaded {
		t.Fatal("LoadAndDelete should return false for already deleted key")
	}

	m.Delete("b")
}

func TestOFHTMapPointerKeyValueEscapes(t *testing.T) {
	var keyMap OFHTMap[*int, int]
	for i := range 10 {
		key := i
		keyMap.Store(&key, i)
	}
	foundKeys := make(map[int]int)
	keyMap.Range(func(key *int, value int) bool {
		foundKeys[value] = *key
		return true
	})
	for i := range 10 {
		if got := foundKeys[i]; got != i {
			t.Fatalf("key for value %d = %d, want %d", i, got, i)
		}
	}

	var valueMap OFHTMap[int, *int]
	for i := range 10 {
		value := i
		actual, loaded := valueMap.LoadOrStore(i, &value)
		if loaded || actual == nil || *actual != i {
			t.Fatalf("LoadOrStore(%d) = (%v, %v), want (%d, false)", i, actual, loaded, i)
		}
	}
	for i := range 10 {
		got, ok := valueMap.Load(i)
		if !ok || got == nil || *got != i {
			t.Fatalf("Load(%d) = (%v, %v), want %d", i, got, ok, i)
		}
	}

	update := 20
	if prev, ok := valueMap.LoadAndUpdate(0, &update); !ok || prev == nil || *prev != 0 {
		t.Fatalf("LoadAndUpdate = (%v, %v), want (0, true)", prev, ok)
	}
	loaded, _ := valueMap.Load(0)
	swap := 30
	if !valueMap.CompareAndSwap(0, loaded, &swap) {
		t.Fatal("CompareAndSwap failed")
	}
	if got, ok := valueMap.Load(0); !ok || got == nil || *got != 30 {
		t.Fatalf("Load after CompareAndSwap = (%v, %v), want 30", got, ok)
	}
}

func TestOFHTMapGrow(t *testing.T) {
	m := NewOFHTMap[int, int](WithCapacity(1))
	for i := range 4096 {
		m.Store(i, i*10)
	}
	for i := range 4096 {
		got, ok := m.Load(i)
		if !ok || got != i*10 {
			t.Fatalf("Load(%d)=(%d,%v), want (%d,true)", i, got, ok, i*10)
		}
	}
	if got := m.Size(); got != 4096 {
		t.Fatalf("Size()=%d, want 4096", got)
	}

	count := 0
	m.Range(func(k, v int) bool {
		if v != k*10 {
			t.Errorf("Range got k=%d, v=%d, want v=%d", k, v, k*10)
		}
		count++
		return true
	})
	if count != 4096 {
		t.Fatalf("Range count=%d, want 4096", count)
	}

	// Test Range early exit
	count = 0
	for range m.All() {
		count++
		if count == 10 {
			break
		}
	}
	if count != 10 {
		t.Fatalf("Range early exit count=%d, want 10", count)
	}
}

func TestOFHTMapTombstoneCleanup(t *testing.T) {
	m := NewOFHTMap[int, int](WithCapacity(1))

	for i := range 4096 {
		m.Store(i, i)
	}
	for i := range 4096 {
		m.Delete(i)
	}
	if got := m.Size(); got != 0 {
		t.Fatalf("Size after deletes=%d, want 0", got)
	}

	for i := range 4096 {
		k := i + 4096
		m.Store(k, i)
	}
	for i := range 4096 {
		k := i + 4096
		got, ok := m.Load(k)
		if !ok || got != i {
			t.Fatalf("Load(%d)=(%d,%v), want (%d,true)", k, got, ok, i)
		}
	}
	if got := m.Size(); got != 4096 {
		t.Fatalf("Size after reinserts=%d, want 4096", got)
	}
}

func TestOFHTMapZeroValueReady(t *testing.T) {
	var m OFHTMap[string, int]

	if got, ok := m.Load("missing"); ok || got != 0 {
		t.Fatalf("Load(missing)=(%d,%v), want (0,false)", got, ok)
	}

	m.Store("a", 1)
	if got, ok := m.Load("a"); !ok || got != 1 {
		t.Fatalf("Load(a) after Store=(%d,%v), want (1,true)", got, ok)
	}

	if got, loaded := m.LoadOrStore("a", 2); !loaded || got != 1 {
		t.Fatalf("LoadOrStore existing=(%d,%v), want (1,true)", got, loaded)
	}
	if got, loaded := m.LoadOrStore("b", 3); loaded || got != 3 {
		t.Fatalf("LoadOrStore new=(%d,%v), want (3,false)", got, loaded)
	}

	if prev, loaded := m.LoadAndUpdate("a", 4); !loaded || prev != 1 {
		t.Fatalf("LoadAndUpdate(a)=(%d,%v), want (1,true)", prev, loaded)
	}
	if prev, loaded := m.LoadAndUpdate("missing", 9); loaded || prev != 0 {
		t.Fatalf("LoadAndUpdate(missing)=(%d,%v), want (0,false)", prev, loaded)
	}

	if !m.CompareAndSwap("a", 4, 5) {
		t.Fatal("CompareAndSwap should succeed")
	}
	if m.CompareAndSwap("a", 4, 6) {
		t.Fatal("CompareAndSwap should fail with stale value")
	}

	if m.CompareAndDelete("a", 4) {
		t.Fatal("CompareAndDelete should fail with stale value")
	}
	if !m.CompareAndDelete("a", 5) {
		t.Fatal("CompareAndDelete should succeed")
	}
	if _, ok := m.Load("a"); ok {
		t.Fatal("key a should be deleted")
	}

	if prev, loaded := m.LoadAndDelete("b"); !loaded || prev != 3 {
		t.Fatalf("LoadAndDelete(b)=(%d,%v), want (3,true)", prev, loaded)
	}
	if prev, loaded := m.LoadAndDelete("b"); loaded || prev != 0 {
		t.Fatalf("LoadAndDelete(b) second=(%d,%v), want (0,false)", prev, loaded)
	}

	count := 0
	m.Range(func(k string, v int) bool {
		count++
		return true
	})
	if count != 0 {
		t.Fatalf("Range count=%d, want 0", count)
	}
}

func TestOFHTMapConcurrentLoadOrStoreSingleWinner(t *testing.T) {
	m := NewOFHTMap[string, int]()
	const goroutines = 64

	var stored atomic.Int32
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := range goroutines {
		go func(v int) {
			defer wg.Done()
			_, loaded := m.LoadOrStore("shared", v)
			if !loaded {
				stored.Add(1)
			}
		}(i)
	}
	wg.Wait()

	if got := stored.Load(); got != 1 {
		t.Fatalf("stored winners=%d, want 1", got)
	}
	if _, ok := m.Load("shared"); !ok {
		t.Fatal("shared key missing")
	}
}

func TestOFHTMap_ConcurrentMixedOperations(t *testing.T) {
	m := NewOFHTMap[int, int]()
	const goroutines = 64
	const opsPerGoroutine = 1000

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for i := range goroutines {
		go func(id int) {
			defer wg.Done()
			for j := range opsPerGoroutine {
				key := (id * opsPerGoroutine) + j

				// 1. Store
				m.Store(key, key*10)

				// 2. Load
				if v, ok := m.Load(key); !ok || v != key*10 {
					t.Errorf("Load(%d) failed: got (%d, %v), want (%d, true)", key, v, ok, key*10)
				}

				// 3. LoadOrStore (should return existing)
				if v, loaded := m.LoadOrStore(key, 9999); !loaded || v != key*10 {
					t.Errorf("LoadOrStore(%d) failed: got (%d, %v), want (%d, true)", key, v, loaded, key*10)
				}

				// 4. CompareAndSwap (Success)
				if !m.CompareAndSwap(key, key*10, key*20) {
					t.Errorf("CompareAndSwap(%d) failed unexpectedly", key)
				}

				// 5. CompareAndSwap (Fail - stale value)
				// We need to wait for other goroutines to potentially not interfere,
				// or ensure we use a strictly invalid value.
				// Since this is highly concurrent, the value might actually be key*10 again
				// if another goroutine just ran through step 1 (Store).
				// We use a completely invalid expected value to ensure failure.
				if m.CompareAndSwap(key, -1, key*30) {
					t.Errorf("CompareAndSwap(%d) succeeded unexpectedly with stale value", key)
				}

				// 6. Delete variants
				switch j % 3 {
				case 0:
					m.Delete(key)
					if _, ok := m.Load(key); ok {
						t.Errorf("Load(%d) succeeded after Delete", key)
					}
				case 1:
					if prev, loaded := m.LoadAndDelete(key); !loaded || prev != key*20 {
						t.Errorf("LoadAndDelete(%d) failed: got (%d, %v), want (%d, true)", key, prev, loaded, key*20)
					}
				default:
					if m.CompareAndDelete(key, -1) {
						t.Errorf("CompareAndDelete(%d) succeeded unexpectedly with stale value", key)
					}
					if !m.CompareAndDelete(key, key*20) {
						t.Errorf("CompareAndDelete(%d) failed unexpectedly", key)
					}
				}
			}
		}(i)
	}

	wg.Wait()

	// Verify final state
	// All keys were deleted
	expectedSize := 0
	if size := m.Size(); size != expectedSize {
		t.Errorf("Final Size() = %d, want %d", size, expectedSize)
	}

	count := 0
	m.Range(func(k, v int) bool {
		count++
		return true
	})
	if count != expectedSize {
		t.Errorf("Range yielded %d items, want %d", count, expectedSize)
	}
}

func TestOFHTMapConcurrentSharedKeyChurn(t *testing.T) {
	m := NewOFHTMap[int, int](WithCapacity(1))
	const (
		goroutines = 32
		ops        = 2000
		keyMask    = 31 // keep key-space tiny to force heavy contention
	)

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := range goroutines {
		go func(id int) {
			defer wg.Done()
			for i := range ops {
				k := (i + id) & keyMask
				v := id*ops + i
				m.Store(k, v)
				if got, ok := m.Load(k); ok && got == v {
					_ = got
				}
				if i&1 == 0 {
					m.Delete(k)
				} else {
					_, _ = m.LoadOrStore(k, v+1)
				}
			}
		}(g)
	}
	wg.Wait()

	// Validate that map is still internally consistent and operable.
	seen := make(map[int]int)
	m.Range(func(k, v int) bool {
		seen[k] = v
		return true
	})
	if len(seen) > keyMask+1 {
		t.Fatalf("unexpected key count: got=%d want<=%d", len(seen), keyMask+1)
	}
	for k, v := range seen {
		got, ok := m.Load(k)
		if !ok || got != v {
			t.Fatalf("post-churn mismatch key=%d got=(%d,%v) want=(%d,true)", k, got, ok, v)
		}
	}
}

func TestOFHTMapClearBasic(t *testing.T) {
	m := NewOFHTMap[int, int](WithCapacity(16))
	for i := range 256 {
		m.Store(i, i+1)
	}
	if got := m.Size(); got != 256 {
		t.Fatalf("Size before Clear=%d, want 256", got)
	}

	m.Clear()
	if got := m.Size(); got != 0 {
		t.Fatalf("Size after Clear=%d, want 0", got)
	}
	for i := range 256 {
		if _, ok := m.Load(i); ok {
			t.Fatalf("Load(%d) should miss after Clear", i)
		}
	}

	// Idempotent clear on an already-empty map.
	m.Clear()
	if got := m.Size(); got != 0 {
		t.Fatalf("Size after second Clear=%d, want 0", got)
	}

	// Map should remain fully usable after clear.
	for i := range 64 {
		m.Store(i, i*10)
	}
	for i := range 64 {
		got, ok := m.Load(i)
		if !ok || got != i*10 {
			t.Fatalf("Load(%d) after Clear+Store=(%d,%v), want (%d,true)", i, got, ok, i*10)
		}
	}
}

func TestOFHTMapSameKeyTombstoneReuse(t *testing.T) {
	if !ofhtEnableSameKeyTombstoneReuse {
		t.Skip("same-key tombstone reuse disabled")
	}
	m := NewOFHTMap[int, int](WithCapacity(1))
	for i := range 10000 {
		actual, loaded := m.LoadOrStore(7, i)
		if loaded {
			t.Fatalf("LoadOrStore iteration %d loaded existing value %d", i, actual)
		}
		if got, ok := m.Load(7); !ok || got != i {
			t.Fatalf("Load iteration %d=(%d,%v), want (%d,true)", i, got, ok, i)
		}
		if prev, loaded := m.LoadAndDelete(7); !loaded || prev != i {
			t.Fatalf("LoadAndDelete iteration %d=(%d,%v), want (%d,true)", i, prev, loaded, i)
		}
		if got := m.Size(); got != 0 {
			t.Fatalf("Size iteration %d=%d, want 0", i, got)
		}
	}

	table := m.table.Load()
	if slotLen := table.mask + 1; slotLen != ofhtMinSlots {
		t.Fatalf("same-key tombstone churn grew table to %d slots, want %d", slotLen, ofhtMinSlots)
	}
	if occupied := table.size.Value(ofhtCntOccupied); occupied != 1 {
		t.Fatalf("occupied slots after reviving one key = %d, want 1", occupied)
	}
}

func TestOFHTMapLongProbeLimitSurvivesResize(t *testing.T) {
	m := NewOFHTMap[int, int](
		WithCapacity(1),
		WithKeyHasher(func(int, uintptr) uintptr { return 0 }),
	)
	const n = 64 + 1
	for i := range n {
		m.Store(i, i*10)
	}
	for i := range n {
		got, ok := m.Load(i)
		if !ok || got != i*10 {
			t.Fatalf("Load(%d)=(%d,%v), want (%d,true)", i, got, ok, i*10)
		}
	}
}

func TestOFHTMapLongProbeLimitRepeatedResizeBadHash(t *testing.T) {
	m := NewOFHTMap[int, int](
		WithCapacity(1),
		WithKeyHasher(func(int, uintptr) uintptr { return 0 }),
	)

	// Push far beyond one probe-limit-triggered resize to stress repeated
	// grow/copy under maximum clustering.
	const n = 64 * 16
	for i := range n {
		m.Store(i, i+1)
	}
	for i := range n {
		got, ok := m.Load(i)
		if !ok || got != i+1 {
			t.Fatalf("Load(%d)=(%d,%v), want (%d,true)", i, got, ok, i+1)
		}
	}
	if got := m.Size(); got != n {
		t.Fatalf("Size()=%d, want %d", got, n)
	}

	table := m.table.Load()
	if table.probeLimit < uintptr(64) {
		t.Fatalf("probeLimit=%d, want >= %d", table.probeLimit, 64)
	}
}

func TestOFHTMapLongProbeLimitConcurrentBadHashMixed(t *testing.T) {
	m := NewOFHTMap[int, int](
		WithCapacity(1),
		WithKeyHasher(func(int, uintptr) uintptr { return 0 }),
	)

	const (
		goroutines = 24
		keysPerG   = 64
	)

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := range goroutines {
		go func(id int) {
			defer wg.Done()
			base := id * keysPerG
			for i := range keysPerG {
				k := base + i
				m.Store(k, k)
				if got, ok := m.Load(k); !ok || got != k {
					t.Errorf("Load(%d)=(%d,%v), want (%d,true)", k, got, ok, k)
				}
				if !m.CompareAndSwap(k, k, k+1) {
					t.Errorf("CompareAndSwap(%d) failed", k)
				}
				if got, ok := m.LoadOrStore(k, -1); !ok || got != k+1 {
					t.Errorf("LoadOrStore(%d)=(%d,%v), want (%d,true)", k, got, ok, k+1)
				}
			}
		}(g)
	}
	wg.Wait()

	expected := goroutines * keysPerG
	if got := m.Size(); got != expected {
		t.Fatalf("Size()=%d, want %d", got, expected)
	}
	for g := range goroutines {
		base := g * keysPerG
		for i := range keysPerG {
			k := base + i
			got, ok := m.Load(k)
			if !ok || got != k+1 {
				t.Fatalf("final Load(%d)=(%d,%v), want (%d,true)", k, got, ok, k+1)
			}
		}
	}
}

func TestOFHTMapAutomaticCompactionCapacity(t *testing.T) {
	testProbeCompaction(t, NewOFHTMap[int, int], 1, 0, func(m *OFHTMap[int, int]) probeTestTable {
		old := m.table.Load()
		occupied := int(old.size.Value(ofhtCntOccupied))
		return probeTestTable{
			shrinkOn:   &m.shrinkOn,
			length:     old.mask + 1,
			growCap:    old.growCap,
			tombstones: old.size.Value(ofhtCntTombstones),
			compact:    func() { m.tryResize(old, occupied) },
		}
	})
}

func TestOFHTMapClearWinsDuringCopy(t *testing.T) {
	m := NewOFHTMap[int, int]()
	m.Store(1, 1)
	old := m.table.Load()
	next := newOFHTTable[int, int](old.mask + 1)
	old.allocating.Store(probeAllocating)
	old.nextTable.Store(next)
	m.Clear()
	// Simulate a writer that saw next before Clear and finished copying
	// afterwards. It must not retry its store on the discarded target.
	if got := m.helpResizeInto(old, next); got != m.table.Load() || got == next {
		t.Fatal("copy returned the table discarded by Clear")
	}
}

func TestOFHTMapCompareWithInterfaceValues(t *testing.T) {
	testCompareInterfaceValues[any](t, NewOFHTMap[int, any](), 1, 2, []int{1}, []int{2})
	type record struct{ Fields [1]any }
	testCompareInterfaceValues(
		t,
		NewOFHTMap[int, record](),
		record{[1]any{1}},
		record{[1]any{2}},
		record{[1]any{[]int{1}}},
		record{[1]any{[]int{2}}},
	)
	testCompareCustomEqualOnce(t, func(opts ...func(*MapConfig)) interfaceComparableMap[any] {
		return NewOFHTMap[int, any](opts...)
	})
}

func TestOFHTMapRangeWaitsForBusySlot(t *testing.T) {
	m := NewOFHTMap[int, int](WithCapacity(128))
	m.Store(42, 1)

	table := m.table.Load()
	var target *ofhtSlot[int, int]
	var origCtrl uint64
	for i := range table.mask + 1 {
		slot := table.slots.At(i)
		ctrl := slot.ctrl.Load()
		if ofhtCtrlState(ctrl) == ofhtStateFull {
			target = slot
			origCtrl = ctrl
			break
		}
	}
	if target == nil {
		t.Fatal("could not locate stored slot")
	}

	// Simulate an in-flight update holding the slot in ofhtStateBusy.
	busyCtrl := (origCtrl &^ ofhtStateMask) | ofhtStateBusy
	if !target.ctrl.CompareAndSwap(origCtrl, busyCtrl) {
		t.Fatal("failed to mark slot busy")
	}

	started := make(chan struct{})
	done := make(chan bool, 1)
	go func() {
		close(started)
		found := false
		m.Range(func(k, v int) bool {
			if k == 42 && v == 2 {
				found = true
			}
			return true
		})
		done <- found
	}()

	<-started
	time.Sleep(time.Millisecond)
	target.val.WriteUnfenced(2)
	target.ctrl.Store(ofhtCtrlUpdate(busyCtrl))
	if !<-done {
		t.Fatal("Range skipped slot that was concurrently in ofhtStateBusy")
	}

	// Concurrent Store + Range stress: an always-present key must never vanish.
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 3; !stop.Load(); i++ {
			m.Store(42, i)
		}
	}()
	for range 200 {
		seen := false
		m.Range(func(k, _ int) bool {
			if k == 42 {
				seen = true
				return false
			}
			return true
		})
		if !seen {
			stop.Store(true)
			wg.Wait()
			t.Fatal("Range missed an always-present key during concurrent Store")
		}
	}
	stop.Store(true)
	wg.Wait()
}

func TestOFHTMapSignedZeroKeyRepresentation(t *testing.T) {
	m := NewOFHTMap[float64, int](WithCapacity(128))
	m.Store(0, 1)
	m.Delete(0)
	// Revive same-key tombstone with -0.0; reinsertion owns the new sign bit.
	m.Store(math.Copysign(0, -1), 2)
	// Updates with +0.0 must preserve the stored -0.0 representation.
	m.Store(0, 3)
	if prev, ok := m.LoadAndUpdate(0, 4); !ok || prev != 3 {
		t.Fatalf("LoadAndUpdate=(%d, %t), want (3, true)", prev, ok)
	}
	if !m.CompareAndSwap(0, 4, 5) {
		t.Fatal("CompareAndSwap failed")
	}
	var keptNegZero bool
	m.Range(func(k float64, v int) bool {
		if k == 0 {
			keptNegZero = math.Signbit(k) && v == 5
		}
		return true
	})
	if !keptNegZero {
		t.Fatal("OFHTMap did not preserve -0 key across tombstone revival and updates")
	}
}
