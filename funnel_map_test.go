package cc

import (
	"fmt"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
)

// ============================================================================
// Basic Tests
// ============================================================================

func TestFunnelMap_StoreLoad(t *testing.T) {
	m := NewFunnelMap[int, int]()

	m.Store(1, 100)
	if v, ok := m.Load(1); !ok || v != 100 {
		t.Fatalf("Load(1) = %v, %v; want 100, true", v, ok)
	}
	if _, ok := m.Load(2); ok {
		t.Fatal("Load(2) should be missing")
	}
}

func TestFunnelMap_StoreLoadString(t *testing.T) {
	m := NewFunnelMap[string, string]()

	m.Store("foo", "bar")
	if v, ok := m.Load("foo"); !ok || v != "bar" {
		t.Fatalf("Load(foo) = %v, %v; want bar, true", v, ok)
	}
}

func TestFunnelMap_Update(t *testing.T) {
	m := NewFunnelMap[int, int]()

	m.Store(1, 1)
	m.Store(1, 2)
	if v, ok := m.Load(1); !ok || v != 2 {
		t.Fatalf("Load(1) after update = %v, %v; want 2, true", v, ok)
	}
}

func TestFunnelMap_Delete(t *testing.T) {
	m := NewFunnelMap[int, int]()

	m.Store(1, 1)
	m.Delete(1)
	if _, ok := m.Load(1); ok {
		t.Fatal("Load after Delete should be missing")
	}
	// delete non-existent key is a no-op
	m.Delete(999)
}

func TestFunnelMap_LoadOrStore(t *testing.T) {
	m := NewFunnelMap[int, int]()

	actual, loaded := m.LoadOrStore(1, 10)
	if loaded || actual != 10 {
		t.Fatalf("LoadOrStore insert: got %v, %v; want 10, false", actual, loaded)
	}
	actual, loaded = m.LoadOrStore(1, 20)
	if !loaded || actual != 10 {
		t.Fatalf("LoadOrStore existing: got %v, %v; want 10, true", actual, loaded)
	}
}

func TestFunnelMap_LoadAndDelete(t *testing.T) {
	m := NewFunnelMap[int, int]()

	m.Store(1, 42)
	prev, ok := m.LoadAndDelete(1)
	if !ok || prev != 42 {
		t.Fatalf("LoadAndDelete: got %v, %v; want 42, true", prev, ok)
	}
	if _, ok = m.Load(1); ok {
		t.Fatal("key should be absent after LoadAndDelete")
	}
	_, ok = m.LoadAndDelete(1)
	if ok {
		t.Fatal("LoadAndDelete on missing key should return false")
	}
}

func TestFunnelMap_Swap(t *testing.T) {
	m := NewFunnelMap[int, int]()

	prev, loaded := m.Swap(1, 10)
	if loaded || prev != 0 {
		t.Fatalf("Swap insert: got %v, %v; want 0, false", prev, loaded)
	}
	prev, loaded = m.Swap(1, 20)
	if !loaded || prev != 10 {
		t.Fatalf("Swap replace: got %v, %v; want 10, true", prev, loaded)
	}
	if v, ok := m.Load(1); !ok || v != 20 {
		t.Fatalf("Load after Swap: got %v, %v; want 20, true", v, ok)
	}
}

func TestFunnelMap_SwapDedupsWithCustomEquality(t *testing.T) {
	m := NewFunnelMap[string, int](WithValueEqual(func(int, int) bool { return true }))

	m.Store("a", 1)
	prev, loaded := m.Swap("a", 2)
	if !loaded || prev != 1 {
		t.Fatalf("Swap = (%d, %v), want (1, true)", prev, loaded)
	}
	if v, ok := m.Load("a"); !ok || v != 1 {
		t.Fatalf("Load after deduped Swap = (%d, %v), want (1, true)", v, ok)
	}
}

func TestFunnelMap_LoadAndUpdate(t *testing.T) {
	m := NewFunnelMap[int, int]()

	_, ok := m.LoadAndUpdate(1, 99)
	if ok {
		t.Fatal("LoadAndUpdate on missing key should return false")
	}
	m.Store(1, 1)
	prev, ok := m.LoadAndUpdate(1, 99)
	if !ok || prev != 1 {
		t.Fatalf("LoadAndUpdate: got %v, %v; want 1, true", prev, ok)
	}
	if v, _ := m.Load(1); v != 99 {
		t.Fatalf("value after LoadAndUpdate: got %v; want 99", v)
	}
}

func TestFunnelMap_Size(t *testing.T) {
	m := NewFunnelMap[int, int]()

	for i := range 100 {
		m.Store(i, i)
	}
	if s := m.Size(); s != 100 {
		t.Fatalf("Size = %d; want 100", s)
	}
	for i := range 50 {
		m.Delete(i)
	}
	if s := m.Size(); s != 50 {
		t.Fatalf("Size after deletes = %d; want 50", s)
	}
}

func TestFunnelMap_Range(t *testing.T) {
	m := NewFunnelMap[int, int]()

	const n = 50
	for i := range n {
		m.Store(i, i*2)
	}

	seen := make(map[int]int)
	m.Range(func(k, v int) bool {
		seen[k] = v
		return true
	})
	if len(seen) != n {
		t.Fatalf("Range saw %d entries; want %d", len(seen), n)
	}
	for k, v := range seen {
		if v != k*2 {
			t.Fatalf("Range: key %d has value %d; want %d", k, v, k*2)
		}
	}
}

func TestFunnelMap_RangeEarlyExit(t *testing.T) {
	m := NewFunnelMap[int, int]()

	for i := range 100 {
		m.Store(i, i)
	}
	count := 0
	m.Range(func(_, _ int) bool {
		count++
		return count < 10
	})
	if count != 10 {
		t.Fatalf("early-exit Range: saw %d; want 10", count)
	}
}

func TestFunnelMap_GrowShrink(t *testing.T) {
	m := NewFunnelMap[int, int]()

	m.Grow(1000)
	for i := range 1000 {
		m.Store(i, i)
	}
	if s := m.Size(); s != 1000 {
		t.Fatalf("Size after Grow+Store = %d; want 1000", s)
	}
	for i := range 1000 {
		m.Delete(i)
	}
	m.Shrink()
	if s := m.Size(); s != 0 {
		t.Fatalf("Size after Shrink = %d; want 0", s)
	}
}

func TestFunnelMap_GrowInt64Key(t *testing.T) {
	const total = 2048
	m := NewFunnelMap[int64, int](WithCapacity(1))
	for i := range total {
		k := int64(i) << 33
		m.Store(k, i)
	}
	for i := range total {
		k := int64(i) << 33
		if got, ok := m.Load(k); !ok || got != i {
			t.Fatalf("Load(%d)=(%d,%v), want (%d,true)", k, got, ok, i)
		}
	}
}

// TestFunnelMap_BulkStoreLoad verifies correctness of storing and loading many entries
// (exercises overflow and resize paths).
func TestFunnelMap_BulkStoreLoad(t *testing.T) {
	const n = 2000
	m := NewFunnelMap[int, int]()

	for i := range n {
		m.Store(i, i*3)
	}
	for i := range n {
		v, ok := m.Load(i)
		if !ok || v != i*3 {
			t.Fatalf("Load(%d) = %v, %v; want %d, true", i, v, ok, i*3)
		}
	}
}

func TestFunnelMap_LoadOrStoreFn(t *testing.T) {
	m := NewFunnelMap[string, int]()

	// 1. Should store since key doesn't exist
	v1, loaded := m.LoadOrStoreFn("key1", func() int { return 100 })
	if loaded || v1 != 100 {
		t.Fatalf("LoadOrStoreFn: expected loaded=false, v=100, got loaded=%v, v=%v", loaded, v1)
	}

	// 2. Should load since key exists, fn should not be executed
	executed := false
	v2, loaded := m.LoadOrStoreFn("key1", func() int {
		executed = true
		return 200
	})
	if !loaded || v2 != 100 || executed {
		t.Fatalf("LoadOrStoreFn: expected loaded=true, v=100, executed=false, got loaded=%v, v=%v, executed=%v", loaded, v2, executed)
	}
}

func TestFunnelMap_CompareAndSwap(t *testing.T) {
	m := NewFunnelMap[string, int]()
	m.Store("key1", 100)

	// 1. Swap with wrong old value
	if swapped := m.CompareAndSwap("key1", 50, 200); swapped {
		t.Fatalf("CompareAndSwap: expected false when old value doesn't match")
	}
	if v, _ := m.Load("key1"); v != 100 {
		t.Fatalf("CompareAndSwap: value should remain 100, got %v", v)
	}

	// 2. Swap with correct old value
	if swapped := m.CompareAndSwap("key1", 100, 200); !swapped {
		t.Fatalf("CompareAndSwap: expected true when old value matches")
	}
	if v, _ := m.Load("key1"); v != 200 {
		t.Fatalf("CompareAndSwap: value should be updated to 200, got %v", v)
	}

	// 3. Swap non-existent key
	if swapped := m.CompareAndSwap("key2", 0, 200); swapped {
		t.Fatalf("CompareAndSwap: expected false for non-existent key")
	}
}

func TestFunnelMap_CompareAndDelete(t *testing.T) {
	m := NewFunnelMap[string, int]()
	m.Store("key1", 100)

	// 1. Delete with wrong old value
	if deleted := m.CompareAndDelete("key1", 50); deleted {
		t.Fatalf("CompareAndDelete: expected false when old value doesn't match")
	}
	if _, ok := m.Load("key1"); !ok {
		t.Fatalf("CompareAndDelete: key should still exist")
	}

	// 2. Delete with correct old value
	if deleted := m.CompareAndDelete("key1", 100); !deleted {
		t.Fatalf("CompareAndDelete: expected true when old value matches")
	}
	if _, ok := m.Load("key1"); ok {
		t.Fatalf("CompareAndDelete: key should be deleted")
	}
}

// Test FunnelMap_Compute with missing values correctly
func TestFunnelMap_Compute_Init(t *testing.T) {
	m := NewFunnelMap[string, int]()

	// 1. Compute on non-existent key
	v1, loaded := m.Compute("key1", func(e *MapEntry[string, int]) {
		if e.Loaded() {
			t.Fatalf("Compute: expected entry to not be loaded")
		}
		e.Update(10)
	})
	if loaded || v1 != 10 {
		t.Fatalf("Compute: expected loaded=false, v=10, got loaded=%v, v=%v", loaded, v1)
	}

	// 2. Verify stored value
	if v, ok := m.Load("key1"); !ok || v != 10 {
		t.Fatalf("Compute: expected key1 to be 10, got %v, %v", v, ok)
	}
}

func TestFunnelMap_AllAndEntries(t *testing.T) {
	m := NewFunnelMap[int, int]()
	for i := range 5 {
		m.Store(i, i*10)
	}

	// Test All()
	countAll := 0
	for k, v := range m.All() {
		if v != k*10 {
			t.Fatalf("All: unexpected value %v for key %v", v, k)
		}
		countAll++
	}
	if countAll != 5 {
		t.Fatalf("All: expected 5 elements, got %v", countAll)
	}

	// Test Entries()
	countEntries := 0
	for e := range m.Entries() {
		if e.Value() != e.Key()*10 {
			t.Fatalf("Entries: unexpected value %v for key %v", e.Value(), e.Key())
		}
		countEntries++
	}
	if countEntries != 5 {
		t.Fatalf("Entries: expected 5 elements, got %v", countEntries)
	}
}

func TestFunnelMap_ToMap(t *testing.T) {
	m := NewFunnelMap[int, int]()
	for i := range 10 {
		m.Store(i, i)
	}

	// 1. Without limit
	mapAll := m.ToMap()
	if len(mapAll) != 10 {
		t.Fatalf("ToMap: expected len 10, got %v", len(mapAll))
	}

	// 2. With limit
	mapLimited := m.ToMap(5)
	if len(mapLimited) != 5 {
		t.Fatalf("ToMap(limit): expected len 5, got %v", len(mapLimited))
	}
}

func TestFunnelMap_Clear(t *testing.T) {
	m := NewFunnelMap[int, int]()
	for i := range 100 {
		m.Store(i, i)
	}

	if m.Size() != 100 {
		t.Fatalf("Clear: setup failed, expected size 100, got %v", m.Size())
	}

	m.Clear()

	if m.Size() != 0 {
		t.Fatalf("Clear: expected size 0, got %v", m.Size())
	}
	// Verify practically empty
	count := 0
	m.Range(func(_, _ int) bool {
		count++
		return true
	})
	if count != 0 {
		t.Fatalf("Clear: range yielded %v elements", count)
	}
}

func TestFunnelMap_CloneTo(t *testing.T) {
	src := NewFunnelMap[int, int]()
	for i := range 50 {
		src.Store(i, i*2)
	}

	dst := NewFunnelMap[int, int]()
	src.CloneTo(dst)

	if dst.Size() != 50 {
		t.Fatalf("CloneTo: expected dst size 50, got %v", dst.Size())
	}

	for i := range 50 {
		if v, ok := dst.Load(i); !ok || v != i*2 {
			t.Fatalf("CloneTo: expected key %v to have value %v, got %v, ok=%v", i, i*2, v, ok)
		}
	}
}

func TestFunnelMap_Compute_UpdateAndDelete(t *testing.T) {
	m := NewFunnelMap[string, int]()
	m.Store("key1", 10)

	// 1. Compute on existing key
	v2, loaded := m.Compute("key1", func(e *MapEntry[string, int]) {
		if !e.Loaded() || e.Value() != 10 {
			t.Fatalf("Compute: expected entry to be loaded with value 10")
		}
		e.Update(20)
	})
	if !loaded || v2 != 20 {
		t.Fatalf("Compute: expected loaded=true, v=20, got loaded=%v, v=%v", loaded, v2)
	}

	// 2. Verify stored value
	if v, ok := m.Load("key1"); !ok || v != 20 {
		t.Fatalf("Compute: expected key1 to be 20, got %v, %v", v, ok)
	}

	// 3. Compute to delete
	_, loaded = m.Compute("key1", func(e *MapEntry[string, int]) {
		e.Delete()
	})
	if !loaded {
		t.Fatalf("Compute: expected loaded=true before deletion")
	}

	// 4. Verify deleted value
	if _, ok := m.Load("key1"); ok {
		t.Fatalf("Compute: expected key to be deleted")
	}
}

func TestFunnelMap_ComputeRange(t *testing.T) {
	m := NewFunnelMap[int, string]()
	for i := range 10 {
		m.Store(i, strconv.Itoa(i))
	}

	// Double values for evens, delete odds
	m.ComputeRange(func(e *MapEntry[int, string]) bool {
		if e.Key()%2 == 0 {
			e.Update(e.Value() + e.Value())
		} else {
			e.Delete()
		}
		return true
	})

	if m.Size() != 5 {
		t.Fatalf("ComputeRange: expected size 5 after deletions, got %v", m.Size())
	}

	for i := range 10 {
		v, ok := m.Load(i)
		if i%2 == 0 {
			if !ok || v != strconv.Itoa(i)+strconv.Itoa(i) {
				t.Fatalf("ComputeRange: expected updated value for key %v", i)
			}
		} else {
			if ok {
				t.Fatalf("ComputeRange: expected key %v to be deleted", i)
			}
		}
	}
}

// ============================================================================
// Concurrent Tests
// ============================================================================

// TestFunnelMap_ConcurrentStoreLoad runs parallel stores on disjoint keys, then
// verifies all entries via Load (avoids relying on potentially-approximate Size).
func TestFunnelMap_ConcurrentStoreLoad(t *testing.T) {
	const goroutines = 16
	const perG = 500

	m := NewFunnelMap[int, int]()
	var wg sync.WaitGroup

	for g := range goroutines {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for i := range perG {
				key := base*perG + i
				m.Store(key, key)
			}
		}(g)
	}
	wg.Wait()

	// Verify all entries via Load (more reliable than Size under concurrent resize)
	for g := range goroutines {
		for i := range perG {
			key := g*perG + i
			if v, ok := m.Load(key); !ok || v != key {
				t.Fatalf("Load(%d) = %v, %v; want %d, true", key, v, ok, key)
			}
		}
	}
}

// TestFunnelMap_ConcurrentReadWrite runs concurrent readers and writers on shared keys.
func TestFunnelMap_ConcurrentReadWrite(t *testing.T) {
	const (
		keys      = 64
		writers   = 4
		readers   = 8
		itersPerW = 2000
	)

	m := NewFunnelMap[int, int64]()
	for i := range keys {
		m.Store(i, 0)
	}

	var writerWg, readerWg sync.WaitGroup
	stop := make(chan struct{})

	for w := range writers {
		writerWg.Add(1)
		go func(id int) {
			defer writerWg.Done()
			for i := range itersPerW {
				key := (id*itersPerW + i) % keys
				m.Swap(key, int64(id*itersPerW+i))
			}
		}(w)
	}

	for range readers {
		readerWg.Add(1)
		go func() {
			defer readerWg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					for i := range keys {
						m.Load(i)
					}
				}
			}
		}()
	}

	writerWg.Wait()
	close(stop)
	readerWg.Wait()
}

// TestFunnelMap_ConcurrentLoadOrStore exercises LoadOrStore races;
// exactly one goroutine should win the insert.
func TestFunnelMap_ConcurrentLoadOrStore(t *testing.T) {
	const goroutines = 32
	const key = 1

	m := NewFunnelMap[int, int]()
	var wins atomic.Int64
	var wg sync.WaitGroup

	for g := range goroutines {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			_, loaded := m.LoadOrStore(key, id)
			if !loaded {
				wins.Add(1)
			}
		}(g)
	}
	wg.Wait()

	if w := wins.Load(); w != 1 {
		t.Fatalf("expected exactly 1 winner for LoadOrStore, got %d", w)
	}
	if _, ok := m.Load(key); !ok {
		t.Fatal("key should exist after LoadOrStore")
	}
}

// TestFunnelMap_ConcurrentDelete exercises concurrent deletes; verifies entries are absent.
func TestFunnelMap_ConcurrentDelete(t *testing.T) {
	const n = 500

	m := NewFunnelMap[int, int]()
	for i := range n {
		m.Store(i, i)
	}

	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(key int) {
			defer wg.Done()
			m.Delete(key)
		}(i)
	}
	wg.Wait()

	// verify all keys are gone
	for i := range n {
		if _, ok := m.Load(i); ok {
			t.Fatalf("key %d should be absent after concurrent delete", i)
		}
	}
}

// TestFunnelMap_ConcurrentGrow triggers concurrent resizes under load and validates
// all entries are accessible.
func TestFunnelMap_ConcurrentGrow(t *testing.T) {
	const goroutines = 8
	const perG = 200

	m := NewFunnelMap[string, int]()
	var wg sync.WaitGroup

	for g := range goroutines {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for i := range perG {
				key := fmt.Sprintf("k%d", base*perG+i)
				m.Store(key, base*perG+i)
			}
		}(g)
	}
	wg.Wait()

	// verify via Load, not Size
	for g := range goroutines {
		for i := range perG {
			key := fmt.Sprintf("k%d", g*perG+i)
			want := g*perG + i
			if v, ok := m.Load(key); !ok || v != want {
				t.Fatalf("Load(%s) = %v, %v; want %d, true", key, v, ok, want)
			}
		}
	}
}

// TestFunnelMap_ConcurrentRange validates Range doesn't panic under concurrent writes.
func TestFunnelMap_ConcurrentRange(t *testing.T) {
	m := NewFunnelMap[int, int]()
	for i := range 200 {
		m.Store(i, i)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
				m.Store(i%200, i)
			}
		}
	}()

	for range 10 {
		m.Range(func(_, _ int) bool { return true })
	}
	close(stop)
	wg.Wait()
}

func TestFunnelMapStoreOverflowWithVacantInlineSlot(t *testing.T) {
	m := NewFunnelMap[int, int](WithKeyHasher(func(int, uintptr) uintptr { return 0 }))
	const overflowKey = int(fEntriesPerBucket)
	for k := 0; k <= overflowKey; k++ {
		m.Store(k, k)
	}
	m.Store(overflowKey, 11) // full root
	if got, ok := m.Load(overflowKey); !ok || got != 11 {
		t.Fatalf("update with full root: Load(%d) = (%d, %t)", overflowKey, got, ok)
	}
	m.Delete(0)
	m.Store(overflowKey, 12) // vacant slot, existing overflow key
	m.Store(0, 13)           // vacant slot, absent key
	seen := make(map[int]int)
	m.Range(func(k, v int) bool {
		if _, ok := seen[k]; ok {
			t.Fatalf("duplicate key %d", k)
		}
		seen[k] = v
		return true
	})
	if len(seen) != overflowKey+1 || m.Size() != len(seen) || seen[overflowKey] != 12 || seen[0] != 13 {
		t.Fatalf("after overflow updates: entries=%v Size=%d", seen, m.Size())
	}
}

func TestFunnelMapComputeRangeOverflow(t *testing.T) {
	m := NewFunnelMap[float64, int](WithKeyHasher(func(float64, uintptr) uintptr { return 0 }))
	const n = 32
	for i := range n {
		m.Store(float64(i), i)
		m.Store(math.NaN(), n+i)
	}
	// Keep half the NaNs and delete the rest by identity. A key lookup
	// cannot distinguish any of these entries, even with a stable hash.
	m.ComputeRange(func(e *MapEntry[float64, int]) bool {
		if e.Value()%2 == 0 {
			e.Delete()
		} else {
			e.Update(e.Value() + 2*n)
		}
		return true
	})
	seen := make(map[int]bool)
	m.Range(func(k float64, v int) bool {
		if v < 2*n || v >= 4*n || v%2 == 0 || seen[v] || math.IsNaN(k) != (v >= 3*n) {
			t.Fatalf("unexpected entry (%v, %d)", k, v)
		}
		seen[v] = true
		return true
	})
	if len(seen) != n || m.Size() != n {
		t.Fatalf("Range=%d Size=%d, want %d", len(seen), m.Size(), n)
	}
	m.ComputeRange(func(e *MapEntry[float64, int]) bool { e.Delete(); return true })
	if m.Size() != 0 {
		t.Fatalf("after deleting all overflow entries, Size=%d", m.Size())
	}
}

func TestFunnelMapComputeRangeSerializesOverflowUpdates(t *testing.T) {
	m := NewFunnelMap[int, int](WithKeyHasher(func(int, uintptr) uintptr { return 0 }))
	const keys, rounds = 16, 100
	for k := range keys {
		m.Store(k, 0)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range rounds {
			for k := range keys {
				m.Compute(k, func(e *MapEntry[int, int]) { e.Update(e.Value() + 1) })
			}
		}
	}()
	for range rounds {
		m.ComputeRange(func(e *MapEntry[int, int]) bool { e.Update(e.Value() + 1); return true })
	}
	wg.Wait()
	for k := range keys {
		if v, ok := m.Load(k); !ok || v != 2*rounds {
			t.Fatalf("Load(%d)=(%d, %v), want %d", k, v, ok, 2*rounds)
		}
	}
}

func TestFunnelMapDeleteLastOverflowShrinks(t *testing.T) {
	m := NewFunnelMap[int, int](WithAutoShrink(), WithKeyHasher(func(int, uintptr) uintptr { return 0 }))
	m.Grow(4096)
	before := (*funnelTable[int, int])(loadPtr(&m.table)).mask + 1
	for k := range int(fEntriesPerBucket) + 1 {
		m.Store(k, k)
	}
	m.Delete(int(fEntriesPerBucket))
	after := (*funnelTable[int, int])(loadPtr(&m.table)).mask + 1
	if after != before/2 || m.Size() != int(fEntriesPerBucket) {
		t.Fatalf("overflow delete: roots %d -> %d, size %d", before, after, m.Size())
	}
}

func TestFunnelMapComputeRangeResizeProcessesRemainingOnce(t *testing.T) {
	// All keys start in root 0. Grow splits overflow back into inline buckets;
	// shrink folds inline buckets back into overflow.
	const n = 64
	for _, tc := range []struct {
		name string
		at   int
	}{
		{"grow", 1},
		{"overflow", int(fEntriesPerBucket) + 3},
		{"shrink", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := NewFunnelMap[int, int](WithKeyHasher(func(k int, _ uintptr) uintptr {
				return uintptr(k) * minTableLen << h2Bits
			}))
			resize := func() { m.Grow(4096) }
			if tc.name == "shrink" {
				resize()
				resize = m.Shrink
			}
			for k := range n {
				m.Store(k, k)
			}
			done := make(chan struct{})
			calls := 0
			m.ComputeRange(func(e *MapEntry[int, int]) bool {
				calls++
				e.Update(e.Value() + 1)
				if calls == tc.at {
					go func() {
						resize()
						close(done)
					}()
					waitForCondition(t, func() bool {
						rs := (*funnelRebuildState)(loadPtr(&m.rs))
						return rs != nil && loadPtr(&rs.newTable) != nil
					})
				}
				return true
			})
			<-done
			if calls != n {
				t.Fatalf("calls=%d, want %d", calls, n)
			}
			for k := range n {
				if v, ok := m.Load(k); !ok || v != k+1 {
					t.Fatalf("Load(%d)=(%d, %t), want (%d, true)", k, v, ok, k+1)
				}
			}
		})
	}

	t.Run("remainingDeleteClearAndAutoShrink", func(t *testing.T) {
		m := NewFunnelMap[float64, int](WithAutoShrink(), WithKeyHasher(func(k float64, _ uintptr) uintptr {
			return uintptr(int(k)+1) << h2Bits
		}))
		old := (*funnelTable[float64, int])(loadPtr(&m.table))
		m.Store(0, 1)
		m.Store(1, 2)
		m.Store(2, 3)
		m.Store(math.NaN(), 9)
		m.Grow(4096)
		m.Delete(1)
		m.Delete(0)
		m.Store(math.Copysign(0, -1), 77)

		seen := map[float64]int{}
		m.computeRangeRemaining(old, 0, nil, func(e *MapEntry[float64, int]) bool {
			if e.Key() == 0 && !math.Signbit(e.Key()) {
				t.Fatalf("expected live -0 key, got +0")
			}
			seen[e.Key()]++
			if e.Key() == 0 {
				e.Update(78)
			} else {
				e.Delete()
			}
			return true
		})
		if len(seen) != 2 || seen[0] != 1 || seen[2] != 1 {
			t.Fatalf("unexpected seen counts: %v", seen)
		}
		if v, ok := m.Load(0); !ok || v != 78 {
			t.Fatalf("Load(0)=(%d, %t), want (78, true)", v, ok)
		}
		if got := (*funnelTable[float64, int])(loadPtr(&m.table)).mask + 1; got != m.minLen {
			t.Fatalf("expected auto-shrink to minLen=%d, got %d", m.minLen, got)
		}

		// Early stop with deletion should still auto-shrink.
		m.Grow(4096)
		m.Store(1, 10)
		calls := 0
		m.computeRangeRemaining(old, 0, nil, func(e *MapEntry[float64, int]) bool {
			calls++
			e.Delete()
			return false
		})
		if calls != 1 {
			t.Fatalf("early stop calls=%d, want 1", calls)
		}
		if got := (*funnelTable[float64, int])(loadPtr(&m.table)).mask + 1; got != m.minLen {
			t.Fatalf("early stop expected shrink to minLen=%d, got %d", m.minLen, got)
		}

		// After Clear, remaining scan must invoke zero callbacks.
		m.Clear()
		m.computeRangeRemaining(old, 0, nil, func(*MapEntry[float64, int]) bool {
			t.Fatal("unexpected callback after Clear")
			return false
		})
	})
}

func TestFunnelMapComputeRangeAutoShrink(t *testing.T) {
	tableLen := func(m *FunnelMap[int, int]) uintptr {
		return (*funnelTable[int, int])(loadPtr(&m.table)).mask + 1
	}
	copying := func(m *FunnelMap[int, int]) bool {
		rs := (*funnelRebuildState)(loadPtr(&m.rs))
		return rs != nil && loadPtr(&rs.newTable) != nil
	}
	testComputeRangeAutoShrink(t, fEntriesPerBucket, NewFunnelMap[int, int], tableLen, copying)

	t.Run("overflowDeleteOnly", func(t *testing.T) {
		for _, earlyStop := range []bool{false, true} {
			t.Run(fmt.Sprintf("earlyStop=%t", earlyStop), func(t *testing.T) {
				m := NewFunnelMap[int, int](
					WithAutoShrink(),
					WithKeyHasher(func(int, uintptr) uintptr { return 0 }),
				)
				m.Grow(int(minTableLen * fEntriesPerBucket * 8))
				grownLen := tableLen(m)
				if grownLen <= minTableLen {
					t.Fatalf("table did not grow: %d", grownLen)
				}
				inlineCount := int(fEntriesPerBucket)
				const overflowCount = 16
				for k := range inlineCount + overflowCount {
					m.Store(k, k)
				}
				// Delete only overflow entries so the inline loop records no deletes.
				deleted := 0
				m.ComputeRange(func(e *MapEntry[int, int]) bool {
					if e.Key() >= inlineCount {
						e.Delete()
						deleted++
						if earlyStop && deleted == overflowCount-1 {
							return false
						}
					}
					return true
				})
				wantSize := inlineCount
				if earlyStop {
					wantSize++
				}
				if m.Size() != wantSize || tableLen(m) != minTableLen {
					t.Fatalf("overflow delete did not shrink: size=%d want=%d tableLen=%d wantLen=%d",
						m.Size(), wantSize, tableLen(m), minTableLen)
				}
				for k := range inlineCount {
					if v, ok := m.Load(k); !ok || v != k {
						t.Fatalf("Load(%d) = (%d, %t), want (%d, true)", k, v, ok, k)
					}
				}
			})
		}
	})
}

func TestFunnelMapCompareWithInterfaceValues(t *testing.T) {
	testCompareInterfaceValues[any](t, NewFunnelMap[int, any](), 1, 2, []int{1}, []int{2})
	type record struct{ Fields [1]any }
	testCompareInterfaceValues(
		t,
		NewFunnelMap[int, record](),
		record{[1]any{1}},
		record{[1]any{2}},
		record{[1]any{[]int{1}}},
		record{[1]any{[]int{2}}},
	)
	testCompareCustomEqualOnce(t, func(opts ...func(*MapConfig)) interfaceComparableMap[any] {
		return NewFunnelMap[int, any](opts...)
	})
}

func TestFunnelMapStoredKeyRepresentationAndShrinkCopy(t *testing.T) {
	t.Run("inlineAndOverflowSignedZero", func(t *testing.T) {
		m := NewFunnelMap[float64, int](
			WithCapacity(32),
			WithKeyHasher(func(float64, uintptr) uintptr { return 0 }),
		)
		// Inline key: Store and Compute updates must preserve stored -0.0.
		m.Store(math.Copysign(0, -1), 1)
		m.Store(0, 2)
		var inlineKept bool
		m.Range(func(k float64, v int) bool {
			if k == 0 {
				inlineKept = math.Signbit(k) && v == 2
			}
			return true
		})
		if !inlineKept {
			t.Fatal("inline Store update did not preserve stored -0 key")
		}

		// Fill inline bucket so the next key lands in the overflow skip list.
		m.Delete(0)
		for i := 1; i <= int(fEntriesPerBucket); i++ {
			m.Store(float64(i), i)
		}
		m.Store(math.Copysign(0, -1), 10)
		m.Store(0, 20)
		var seenNegZero bool
		actual, loaded := m.Compute(0, func(e *MapEntry[float64, int]) {
			seenNegZero = e.Loaded() && e.Key() == 0 && math.Signbit(e.Key()) && e.Value() == 20
			e.Update(30)
		})
		if !loaded || actual != 30 || !seenNegZero {
			t.Fatalf("overflow Compute=(%d, %t, seenNegZero=%t), want (30, true, true)", actual, loaded, seenNegZero)
		}
		var overflowKept bool
		m.Range(func(k float64, v int) bool {
			if k == 0 {
				overflowKept = math.Signbit(k) && v == 30
			}
			return true
		})
		if !overflowKept {
			t.Fatal("overflow Compute update did not preserve stored -0 key")
		}
	})

	t.Run("shrinkSkipsKeyRehash", func(t *testing.T) {
		var hashCalls atomic.Int64
		m := NewFunnelMap[int, int](
			WithKeyHasher(func(k int, _ uintptr) uintptr {
				hashCalls.Add(1)
				return uintptr(k+1) << h2Bits
			}),
		)
		m.Grow(4096)
		for i := range 32 {
			m.Store(i, i)
		}
		before := hashCalls.Load()
		m.Shrink()
		if got := hashCalls.Load() - before; got != 0 {
			t.Fatalf("Shrink rehashed inline entries %d times, want 0", got)
		}
		for i := range 32 {
			if v, ok := m.Load(i); !ok || v != i {
				t.Fatalf("Load(%d)=(%d, %t), want (%d, true)", i, v, ok, i)
			}
		}
	})
}

func TestFunnelMapComputeRangeRemainingDefersShrink(t *testing.T) {
	// Cover both inline and overflow deletes.
	m := NewFunnelMap[int, int](WithAutoShrink(), WithCapacity(512),
		WithKeyHasher(func(k int, _ uintptr) uintptr { return uintptr(k%8) << h2Bits }))
	old := (*funnelTable[int, int])(loadPtr(&m.table))
	testRemainingShrink(t, m, func() uintptr {
		return (*funnelTable[int, int])(loadPtr(&m.table)).mask + 1
	}, func(yield func(*MapEntry[int, int]) bool) {
		m.computeRangeRemaining(old, 0, nil, yield)
	})
}
