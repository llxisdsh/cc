//go:build !race && ((go1.26 && !go1.28 && amd64 && goexperiment.simd) || (go1.28 && goexperiment.simdstable))

package cc

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func TestV28MapZeroValue(t *testing.T) {
	var m V28Map[string, int]

	if _, ok := m.Load("missing"); ok {
		t.Fatal("zero-value Load hit")
	}
	if got := m.Size(); got != 0 {
		t.Fatalf("zero-value Size = %d, want 0", got)
	}
	called := false
	m.Range(func(string, int) bool {
		called = true
		return true
	})
	if called {
		t.Fatal("zero-value Range yielded an entry")
	}
	m.Delete("missing")
	if prev, ok := m.LoadAndUpdate("missing", 1); ok || prev != 0 {
		t.Fatalf("zero-value LoadAndUpdate = (%d, %v), want (0, false)", prev, ok)
	}
	if prev, ok := m.LoadAndDelete("missing"); ok || prev != 0 {
		t.Fatalf("zero-value LoadAndDelete = (%d, %v), want (0, false)", prev, ok)
	}
	if m.CompareAndSwap("missing", 0, 1) {
		t.Fatal("zero-value CompareAndSwap succeeded")
	}
	if m.CompareAndDelete("missing", 0) {
		t.Fatal("zero-value CompareAndDelete succeeded")
	}
	m.Clear()

	m.Store("a", 1)
	if v, ok := m.Load("a"); !ok || v != 1 {
		t.Fatalf("zero-value Store/Load = (%d, %v), want (1, true)", v, ok)
	}
	if !m.CompareAndSwap("a", 1, 2) {
		t.Fatal("CompareAndSwap after zero-value Store failed")
	}
	m.Clear()
	if _, ok := m.Load("a"); ok {
		t.Fatal("Clear did not remove zero-value initialized key")
	}

	var c V28Map[string, int]
	actual, loaded := c.Compute("k", func(e *MapEntry[string, int]) {
		if e.Loaded() {
			t.Fatal("zero-value Compute insert reported loaded")
		}
		e.Update(3)
	})
	if loaded || actual != 3 {
		t.Fatalf("zero-value Compute = (%d, %v), want (3, false)", actual, loaded)
	}
}

func TestV28MapPointerKeyValueEscapes(t *testing.T) {
	var keyMap V28Map[*int, int]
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

	var valueMap V28Map[int, *int]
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

func TestV28MapBasicOperations(t *testing.T) {
	m := NewV28Map[string, int](WithCapacity(8))

	if _, ok := m.Load("missing"); ok {
		t.Fatal("unexpected hit for missing key")
	}
	if actual, loaded := m.LoadOrStore("a", 1); loaded || actual != 1 {
		t.Fatalf("LoadOrStore insert = (%d, %v), want (1, false)", actual, loaded)
	}
	if actual, loaded := m.LoadOrStore("a", 2); !loaded || actual != 1 {
		t.Fatalf("LoadOrStore hit = (%d, %v), want (1, true)", actual, loaded)
	}
	if prev, ok := m.LoadAndUpdate("a", 3); !ok || prev != 1 {
		t.Fatalf("LoadAndUpdate = (%d, %v), want (1, true)", prev, ok)
	}
	if v, ok := m.Load("a"); !ok || v != 3 {
		t.Fatalf("Load = (%d, %v), want (3, true)", v, ok)
	}
	actual, loaded := m.Compute("a", func(e *MapEntry[string, int]) {
		if !e.Loaded() || e.Value() != 3 {
			t.Fatalf("Compute callback = (%d, %v), want (3, true)", e.Value(), e.Loaded())
		}
		e.Update(4)
	})
	if !loaded || actual != 4 {
		t.Fatalf("Compute update = (%d, %v), want (4, true)", actual, loaded)
	}
	if !m.CompareAndSwap("a", 4, 5) {
		t.Fatal("CompareAndSwap failed")
	}
	if m.CompareAndSwap("a", 4, 6) {
		t.Fatal("CompareAndSwap succeeded with stale value")
	}
	if !m.CompareAndDelete("a", 5) {
		t.Fatal("CompareAndDelete failed")
	}
	if _, ok := m.Load("a"); ok {
		t.Fatal("key survived CompareAndDelete")
	}
}

func TestV28MapStructKeyResize(t *testing.T) {
	type key struct{ a, b uint64 }
	m := NewV28Map[key, int]()
	const n = 1024
	for i := range n {
		m.Store(key{uint64(i / 32), uint64(i % 32)}, i)
	}
	for i := range n {
		k := key{uint64(i / 32), uint64(i % 32)}
		if v, ok := m.Load(k); !ok || v != i {
			t.Fatalf("Load(%v) = (%d, %v), want (%d, true)", k, v, ok, i)
		}
	}
}

func TestV28MapStringKeySemantics(t *testing.T) {
	var m V28Map[string, int]
	stored := "same-content"
	lookup := strings.Clone(stored)

	m.Store(stored, 7)
	if v, ok := m.Load(lookup); !ok || v != 7 {
		t.Fatalf("Load(equal string) = (%d, %v), want (7, true)", v, ok)
	}
}

func TestV28MapFloatKeySemantics(t *testing.T) {
	var m V28Map[float64, int]

	m.Store(0.0, 9)
	if v, ok := m.Load(math.Copysign(0, -1)); !ok || v != 9 {
		t.Fatalf("Load(-0) = (%d, %v), want (9, true)", v, ok)
	}
}

func TestV28MapIntHashPartsAvoidsPowerOfTwoStrideClustering(t *testing.T) {
	const buckets = uintptr(1024)
	const samplesPerBucket = uintptr(4)
	counts := make([]int, buckets)
	for i := uintptr(0); i < buckets*samplesPerBucket; i++ {
		_, start := v28HashParts(i*v28SlotsPerBucket*buckets, true, buckets-1)
		counts[start]++
	}
	nonEmpty := 0
	maxBucket := 0
	for _, c := range counts {
		if c == 0 {
			continue
		}
		nonEmpty++
		maxBucket = max(maxBucket, c)
	}
	if nonEmpty < int(buckets*3/4) || maxBucket > 8 {
		t.Fatalf("stride distribution: nonEmpty=%d maxBucket=%d, want broad distribution",
			nonEmpty, maxBucket)
	}
}

func TestV28FullBits(t *testing.T) {
	b := newV28Table[int, int](v28MinBuckets).bucket(0, int(v28VectorBytes))
	b.ctrl().Store(0xff018002) // Control bytes share the SIMD load with the tags.
	for seed := range 256 {
		var want v28Bits
		for i := range v28SlotsPerBucket {
			tag := uint8(seed + int(i)*17)
			v28StoreTag(b, i, tag)
			if tag > v28TagDeleted {
				want |= 1 << i
			}
		}
		if got := v28FullBits(v28LoadTagWords(b)); got != want {
			t.Fatalf("seed %d: full lanes = %#x, want %#x", seed, got, want)
		}
	}
}

func TestV28SIMDMasks(t *testing.T) {
	table := newV28Table[int, int](v28MinBuckets)
	bucket := table.bucket(0, v28TagWords{}.Len())
	data := unsafe.Slice((*byte)(table.buckets), v28VectorBytes)
	check := func(tag uint8) {
		t.Helper()
		var want [4]v28Bits
		for i := uintptr(0); i < v28SlotsPerBucket; i++ {
			bit := v28Bits(1) << i
			if data[i] == tag {
				want[0] |= bit
			}
			if data[i] == v28TagEmpty {
				want[1] |= bit
			}
			if data[i] == v28TagDeleted {
				want[2] |= bit
			}
			if data[i] > v28TagDeleted {
				want[3] |= bit
			}
		}
		words := v28LoadTagWords(bucket)
		match := v28Match(words, tag)
		got := [4]v28Bits{v28MaskBits(match), v28EmptyBits(words), v28DeletedBits(words), v28FullBits(words)}
		if got != want {
			t.Fatalf("tag=%#x data=%x: masks=%x, want %x", tag, data, got, want)
		}
		left := want[0]
		for v28AnyMatch(match) {
			lane := v28FirstMatch(match)
			if left == 0 || lane != v28FirstLane(left) {
				t.Fatalf("tag=%#x: got lane %d for remaining mask %#x", tag, lane, left)
			}
			left &= left - 1
			match = v28NextMatch(match, lane)
		}
		if left != 0 {
			t.Fatalf("tag=%#x: missing lanes %#x", tag, left)
		}
	}
	for value := range 256 {
		for i := range data {
			data[i] = uint8(value)
		}
		copy(data[v28SlotsPerBucket:], []byte{0, 1, uint8(value), 0xff})
		check(uint8(value))
		check(uint8(value + 1))
	}
	rng := rand.New(rand.NewPCG(1234, 5678))
	for range 4096 {
		tag := uint8(rng.Uint32())
		for i := range data {
			switch rng.IntN(4) {
			case 0:
				data[i] = v28TagEmpty
			case 1:
				data[i] = v28TagDeleted
			case 2:
				data[i] = tag
			default:
				data[i] = uint8(rng.Uint32())
			}
		}
		check(tag)
	}
}

func TestV28MapHashPartsTagsAvoidReservedStates(t *testing.T) {
	const mask = uintptr(1023)
	for i := uintptr(0); i < 4096; i++ {
		intTag, _ := v28HashParts(i, true, mask)
		if intTag < 2 {
			t.Fatalf("int tag %#x for hash %d uses reserved state", intTag, i)
		}
		hashTag, start := v28HashParts(i, false, mask)
		if hashTag < 2 {
			t.Fatalf("hash tag %#x for hash %d uses reserved state", hashTag, i)
		}
		if start != (i>>8)&mask {
			t.Fatalf("hash start = %d, want %d", start, (i>>8)&mask)
		}
	}
}

func TestV28MapSkippedWritesDoNotPublish(t *testing.T) {
	var m V28Map[int, int]
	const key = 42

	m.Store(key, key)
	table := m.table.Load()
	if table == nil {
		t.Fatal("table is nil")
	}
	keyCopy := key
	_, start := v28HashParts(m.hashKey(&keyCopy), m.intKey, table.mask)
	b := table.bucket(start, int(v28VectorBytes))
	ctrl := b.ctrl().Load()

	if actual, loaded := m.LoadOrStore(key, 99); !loaded || actual != key {
		t.Fatalf("LoadOrStore = (%d, %v), want (%d, true)", actual, loaded, key)
	}
	if got := b.ctrl().Load(); got != ctrl {
		t.Fatalf("LoadOrStore bumped ctrl: got %#x, want %#x", got, ctrl)
	}
	if previous, loaded := m.LoadAndUpdate(key, key); !loaded || previous != key {
		t.Fatalf("LoadAndUpdate = (%d, %v), want (%d, true)", previous, loaded, key)
	}
	if got := b.ctrl().Load(); got != ctrl {
		t.Fatalf("LoadAndUpdate bumped ctrl: got %#x, want %#x", got, ctrl)
	}
	m.Store(key, key)
	if got := b.ctrl().Load(); got != ctrl {
		t.Fatalf("Store bumped ctrl: got %#x, want %#x", got, ctrl)
	}
	if m.CompareAndSwap(key, key+1, key+2) {
		t.Fatal("CompareAndSwap with mismatched old succeeded")
	}
	if got := b.ctrl().Load(); got != ctrl {
		t.Fatalf("failed CompareAndSwap bumped ctrl: got %#x, want %#x", got, ctrl)
	}
	if !m.CompareAndSwap(key, key, key) {
		t.Fatal("CompareAndSwap with equal old/new failed")
	}
	if value, ok := m.Load(key); !ok || value != key {
		t.Fatalf("Load after same-value CompareAndSwap = (%d, %v), want (%d, true)", value, ok, key)
	}
	ctrl = b.ctrl().Load()
	if m.CompareAndDelete(key, key+1) {
		t.Fatal("CompareAndDelete with mismatched old succeeded")
	}
	if got := b.ctrl().Load(); got != ctrl {
		t.Fatalf("failed CompareAndDelete bumped ctrl: got %#x, want %#x", got, ctrl)
	}
}

func TestV28MapCompareAndSwapStoresDespiteCustomEquality(t *testing.T) {
	m := NewV28Map[string, int](WithValueEqual(func(int, int) bool { return true }))

	m.Store("a", 1)
	if !m.CompareAndSwap("a", 99, 2) {
		t.Fatal("CompareAndSwap should succeed with custom equality")
	}
	if v, ok := m.Load("a"); !ok || v != 2 {
		t.Fatalf("Load after CompareAndSwap = (%d, %v), want (2, true)", v, ok)
	}
}

func TestV28MapLoadAndUpdateDoesNotInsert(t *testing.T) {
	var m V28Map[int, int]

	if previous, loaded := m.LoadAndUpdate(1, 10); loaded || previous != 0 {
		t.Fatalf("missing LoadAndUpdate = (%d, %v), want (0, false)", previous, loaded)
	}
	if _, ok := m.Load(1); ok {
		t.Fatal("LoadAndUpdate inserted missing key")
	}

	m.Store(1, 1)
	if previous, loaded := m.LoadAndDelete(1); !loaded || previous != 1 {
		t.Fatalf("LoadAndDelete = (%d, %v), want (1, true)", previous, loaded)
	}
	if previous, loaded := m.LoadAndUpdate(1, 10); loaded || previous != 0 {
		t.Fatalf("tombstone LoadAndUpdate = (%d, %v), want (0, false)", previous, loaded)
	}
	if _, ok := m.Load(1); ok {
		t.Fatal("LoadAndUpdate revived deleted key")
	}
}

func TestV28MapComputeInsertDelete(t *testing.T) {
	m := NewV28Map[string, int]()

	actual, loaded := m.Compute("k", func(e *MapEntry[string, int]) {
		if e.Loaded() {
			t.Fatal("new key reported loaded")
		}
		e.Update(10)
	})
	if loaded || actual != 10 {
		t.Fatalf("Compute insert = (%d, %v), want (10, false)", actual, loaded)
	}

	actual, loaded = m.Compute("k", func(e *MapEntry[string, int]) {
		if !e.Loaded() || e.Value() != 10 {
			t.Fatalf("loaded callback = (%d, %v), want (10, true)", e.Value(), e.Loaded())
		}
		e.Delete()
	})
	if !loaded || actual != 0 {
		t.Fatalf("Compute delete = (%d, %v), want (0, true)", actual, loaded)
	}
	if _, ok := m.Load("k"); ok {
		t.Fatal("deleted key still visible")
	}
}

func TestV28MapDeleteCompactsOnResize(t *testing.T) {
	m := NewV28Map[int, int](WithCapacity(64))
	for i := 0; i < 64; i++ {
		m.Store(i, i)
	}
	for i := 0; i < 48; i++ {
		m.Delete(i)
	}
	if stats := m.stats(); stats.Live != 16 || stats.Tombstones != 48 || stats.TombstoneLanes != 48 {
		t.Fatalf("stats after delete = %+v, want live=16 tombstones=48 tombstoneLanes=48", stats)
	}
	for i := 64; i < 160; i++ {
		m.Store(i, i)
	}
	for i := 48; i < 160; i++ {
		v, ok := m.Load(i)
		if !ok || v != i {
			t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", i, v, ok, i)
		}
	}
}

func TestV28MapLoadAcrossFullAndDeletedBuckets(t *testing.T) {
	n := int(v28SlotsPerBucket*3 + 1)
	m := NewV28Map[int, int](WithCapacity(n), WithKeyHasher(func(int, uintptr) uintptr { return 0 }))
	for i := range n {
		m.Store(i, i+1)
	}
	for i := range n {
		if value, ok := m.Load(i); !ok || value != i+1 {
			t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", i, value, ok, i+1)
		}
	}
	for i := 0; i < n; i += 3 {
		m.Delete(i)
	}
	for i := range n + 1 {
		value, ok := m.Load(i)
		wantOK := i < n && i%3 != 0
		if ok != wantOK || (ok && value != i+1) {
			t.Fatalf("Load(%d) after deletes = (%d, %v), want present=%v", i, value, ok, wantOK)
		}
	}
}

func TestV28MapLoadAllocs(t *testing.T) {
	m := NewV28Map[string, int]()
	m.Store("present", 1)
	allocs := testing.AllocsPerRun(100, func() {
		if value, ok := m.Load("present"); !ok || value != 1 {
			t.Fatal("lost key")
		}
		if _, ok := m.Load("missing"); ok {
			t.Fatal("unexpected hit")
		}
	})
	if allocs != 0 {
		t.Fatalf("Load allocations = %g, want 0", allocs)
	}
}

func TestV28MapSameKeyTombstoneReuse(t *testing.T) {
	if !v28EnableSameKeyTombstoneReuse {
		t.Skip("same-key tombstone reuse disabled")
	}
	m := NewV28Map[int, int](
		WithCapacity(8),
		WithKeyHasher(func(int, uintptr) uintptr { return 0 }),
	)

	for i := range int(v28SlotsPerBucket) {
		m.Store(i, i*10)
	}
	before := m.stats()
	if before.Live != v28SlotsPerBucket || before.Occupied != v28SlotsPerBucket || before.Tombstones != 0 {
		t.Fatalf("stats before delete = %+v, want live=%d occupied=%d tombstones=0", before, v28SlotsPerBucket, v28SlotsPerBucket)
	}
	if empty := v28EmptyBits(v28LoadTagWords(m.table.Load().bucket(0, int(v28VectorBytes)))); empty != 0 {
		t.Fatalf("test bucket has empty lanes before delete: %#x", empty)
	}

	const key = 1
	if prev, ok := m.LoadAndDelete(key); !ok || prev != 10 {
		t.Fatalf("LoadAndDelete = (%d, %v), want (10, true)", prev, ok)
	}
	if empty := v28EmptyBits(v28LoadTagWords(m.table.Load().bucket(0, int(v28VectorBytes)))); empty != 0 {
		t.Fatalf("test bucket has empty lanes after delete: %#x", empty)
	}
	if stats := m.stats(); stats.Live != before.Live-1 || stats.Occupied != before.Occupied || stats.Tombstones != 1 {
		t.Fatalf("stats after delete = %+v, want live=%d occupied=%d tombstones=1", stats, before.Live-1, before.Occupied)
	}
	if actual, loaded := m.LoadOrStore(key, 20); loaded || actual != 20 {
		t.Fatalf("LoadOrStore after delete = (%d, %v), want (20, false)", actual, loaded)
	}
	if v, ok := m.Load(key); !ok || v != 20 {
		t.Fatalf("Load revived key = (%d, %v), want (20, true)", v, ok)
	}
	if stats := m.stats(); stats.Live != before.Live || stats.Occupied != before.Occupied || stats.Tombstones != 0 {
		t.Fatalf("stats after reuse = %+v, want live=%d occupied=%d tombstones=0", stats, before.Live, before.Occupied)
	}
}

func TestV28MapDifferentKeyTombstoneReuse(t *testing.T) {
	if !v28EnableTerminalTombstoneReuse {
		t.Skip("terminal tombstone reuse disabled")
	}
	m := NewV28Map[int, int](
		WithCapacity(8),
		WithKeyHasher(func(int, uintptr) uintptr { return 0 }),
	)

	m.Store(1, 10)
	m.Store(2, 20)
	before := m.stats()
	if before.Live != 2 || before.Occupied != 2 || before.Tombstones != 0 {
		t.Fatalf("stats before delete = %+v, want live=2 occupied=2 tombstones=0", before)
	}

	m.Delete(1)
	afterDelete := m.stats()
	if afterDelete.Live != 1 || afterDelete.Occupied != before.Occupied || afterDelete.Tombstones != 1 {
		t.Fatalf("stats after delete = %+v, want live=1 occupied=%d tombstones=1", afterDelete, before.Occupied)
	}

	m.Store(3, 30)
	afterReuse := m.stats()
	if afterReuse.Live != 2 || afterReuse.Occupied != before.Occupied || afterReuse.Tombstones != 0 {
		t.Fatalf("stats after different-key reuse = %+v, want live=2 occupied=%d tombstones=0", afterReuse, before.Occupied)
	}
	if _, ok := m.Load(1); ok {
		t.Fatal("deleted key 1 was revived")
	}
	for key, want := range map[int]int{2: 20, 3: 30} {
		got, ok := m.Load(key)
		if !ok || got != want {
			t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", key, got, ok, want)
		}
	}
}

func BenchmarkV28MapDifferentKeyTombstoneChurn(b *testing.B) {
	if !v28EnableTerminalTombstoneReuse {
		b.Skip("terminal tombstone reuse disabled")
	}
	const bucketCount = 1024
	m := NewV28Map[int, int](
		WithCapacity(bucketCount*2),
		WithKeyHasher(func(key int, _ uintptr) uintptr {
			bucket := key & (bucketCount - 1)
			tag := (key / bucketCount) & 0xff
			return uintptr(bucket<<8) | uintptr(tag)
		}),
	)
	current := make([]int, bucketCount)
	for i := range bucketCount {
		current[i] = i
		m.Store(i, i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bucket := i & (bucketCount - 1)
		old := current[bucket]
		next := old + bucketCount
		m.Delete(old)
		m.Store(next, next)
		current[bucket] = next
	}
	b.StopTimer()

	stats := m.stats()
	b.ReportMetric(float64(stats.Buckets), "buckets")
	b.ReportMetric(float64(stats.Occupied), "occupied")
	b.ReportMetric(float64(stats.Tombstones), "tombstones")
	b.ReportMetric(float64(stats.MaxProbe), "max_probe")
}

func TestV28MapRangeSnapshotDoesNotRepeatBucketAfterMutation(t *testing.T) {
	m := NewV28Map[int, int](
		WithCapacity(8),
		WithKeyHasher(func(int, uintptr) uintptr { return 0 }),
	)
	for i := 0; i < 3; i++ {
		m.Store(i, i)
	}

	seen := map[int]int{}
	mutated := false
	m.Range(func(k, v int) bool {
		seen[k]++
		if !mutated {
			mutated = true
			m.Store(2, 20)
		}
		return true
	})

	for i := 0; i < 3; i++ {
		if seen[i] != 1 {
			t.Fatalf("Range yielded key %d %d times, want once; seen=%v", i, seen[i], seen)
		}
	}
}

func TestV28MapConcurrentInsertLoad(t *testing.T) {
	const n = 4096
	m := NewV28Map[int, int](WithCapacity(n))

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		start := g * (n / 8)
		end := start + n/8
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := start; i < end; i++ {
				m.Store(i, i+1)
			}
		}()
	}
	wg.Wait()

	if got := m.Size(); got != n {
		t.Fatalf("Size = %d, want %d", got, n)
	}
	for i := 0; i < n; i++ {
		v, ok := m.Load(i)
		if !ok || v != i+1 {
			t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", i, v, ok, i+1)
		}
	}
}

func TestV28MapConcurrentResize(t *testing.T) {
	const n = 8192
	m := NewV28Map[int, int](WithCapacity(1))

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		start := g * (n / 16)
		end := start + n/16
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := start; i < end; i++ {
				m.Store(i, i+1)
			}
		}()
	}
	wg.Wait()

	if got := m.Size(); got != n {
		t.Fatalf("Size = %d, want %d", got, n)
	}
	for i := 0; i < n; i++ {
		v, ok := m.Load(i)
		if !ok || v != i+1 {
			t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", i, v, ok, i+1)
		}
	}
}

// Wide values exercise the entry snapshot path and catch torn reads on weakly
// ordered architectures.
type v28WideValue struct {
	a uint64
	_ [15]uint64
	b uint64
	_ [15]uint64
	c uint64
	_ [15]uint64
	d uint64
}

const v28WideValueMask = uint64(0x55aa55aa55aa55aa)

func newV28WideValue(n uint64) v28WideValue {
	c := n ^ v28WideValueMask
	return v28WideValue{a: n, b: ^n, c: c, d: ^c}
}

func validV28WideValue(v v28WideValue) bool {
	return v.b == ^v.a && v.c == v.a^v28WideValueMask && v.d == ^v.c
}

func TestV28MapWideValueSnapshot(t *testing.T) {
	var m V28Map[int, v28WideValue]
	m.Store(1, newV28WideValue(1))

	stop := make(chan struct{})
	var writers sync.WaitGroup
	var sequence atomic.Uint64
	for range 2 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				m.Store(1, newV28WideValue(sequence.Add(1)))
			}
		}()
	}
	defer func() {
		close(stop)
		writers.Wait()
	}()

	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			return
		default:
			value, ok := m.Load(1)
			if ok && !validV28WideValue(value) {
				t.Fatalf("Load returned a torn wide value: %+v", value)
			}
		}
	}
}

func TestV28MapStringResize(t *testing.T) {
	const n = 3000
	m := NewV28Map[string, int]()
	for i := 0; i < n; i++ {
		m.Store(strconv.Itoa(i), i)
	}
	for i := 0; i < n; i++ {
		v, ok := m.Load(strconv.Itoa(i))
		if !ok || v != i {
			t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", i, v, ok, i)
		}
	}
}

func TestV28MapLongProbeLimitSurvivesResizeBadHash(t *testing.T) {
	n := int(v28SlotsPerBucket)*64*3 + 1
	m := NewV28Map[int, int](
		WithCapacity(1),
		WithKeyHasher(func(int, uintptr) uintptr { return 0 }),
	)

	for i := 0; i < n; i++ {
		m.Store(i, i+1)
	}
	for i := 0; i < n; i++ {
		v, ok := m.Load(i)
		if !ok || v != i+1 {
			t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", i, v, ok, i+1)
		}
	}

	table := m.table.Load()
	if table == nil {
		t.Fatal("table is nil")
	}
	if table.probeLimit <= uintptr(64) {
		t.Fatalf("probeLimit = %d, want > baseline %d", table.probeLimit, 64)
	}
}

func TestV28MapBucketAndEntryAlignment(t *testing.T) {
	size := uintptr(v28TagWords{}.Len())
	if size != v28VectorBytes || v28SlotsPerBucket != size-v28CtrlBytes {
		t.Fatalf("layout = (%d, %d), vector bytes = %d", v28VectorBytes, v28SlotsPerBucket, size)
	}
	table := newV28Table[int, int](v28MinBuckets)
	checkProbeTableLayout(t, unsafe.Sizeof(*table), 14, unsafe.Offsetof(table.nextTable),
		unsafe.Offsetof(table.size)+unsafe.Offsetof(table.size.mask), unsafe.Offsetof(table.copyIdx))
	bucketBase := uintptr(table.buckets)
	if bucketBase&(size-1) != 0 {
		t.Fatalf("bucket base = %#x, want %d-byte aligned", bucketBase, size)
	}
	for i := range table.bucketLen() {
		b := table.bucket(i, v28TagWords{}.Len())
		if uintptr(b.ptr) != bucketBase+i*size || b.slots != v28SlotsPerBucket {
			t.Fatalf("bucket %d: incorrect stride or slot count", i)
		}
		if uintptr(unsafe.Pointer(b.ctrl())) != bucketBase+(i+1)*size-v28CtrlBytes {
			t.Fatalf("bucket %d: ctrl is not the last word", i)
		}
	}
	entryBase := uintptr(unsafe.Pointer(table.entries.At(0)))
	if entryBase&(size-1) != 0 {
		t.Fatalf("entry base = %#x, want %d-byte aligned", entryBase, size)
	}
}

func TestV28MapPackedBuckets(t *testing.T) {
	table := newV28Table[int, int](v28MinBuckets)
	// Populate raw records independently of bucket(), ctrl() and v28StoreTag.
	data := unsafe.Slice((*byte)(table.buckets), table.bucketLen()*v28VectorBytes)
	for i := range table.bucketLen() {
		record := data[i*v28VectorBytes : (i+1)*v28VectorBytes]
		for lane := range v28SlotsPerBucket {
			record[lane] = byte(i + 2)
		}
		binary.NativeEndian.PutUint32(record[v28SlotsPerBucket:], uint32(i+2)*0x01010101)
	}
	want := v28Bits(1)<<v28SlotsPerBucket - 1
	for i := range table.bucketLen() {
		b := table.bucket(i, v28TagWords{}.Len())
		if got := b.ctrl().Load(); got != uint32(i+2)*0x01010101 {
			t.Fatalf("bucket %d: wrong ctrl %#x", i, got)
		}
		if got := v28MaskBits(v28Match(v28LoadTagWords(b), byte(i+2))); got != want {
			t.Fatalf("bucket %d: matched %#x, want %#x", i, got, want)
		}
	}
}

func TestV28MapAutomaticCompactionCapacity(t *testing.T) {
	testProbeCompaction(t, NewV28Map[int, int], int(v28SlotsPerBucket), 8, func(m *V28Map[int, int]) probeTestTable {
		old := m.table.Load()
		occupied := int(old.size.Value(v28CntOccupied))
		return probeTestTable{
			shrinkOn:   &m.shrinkOn,
			length:     old.mask + 1,
			growCap:    old.growCap,
			tombstones: old.size.Value(v28CntTombstones),
			compact:    func() { m.tryResize(old, occupied) },
		}
	})
}

func TestV28MapCompareWithInterfaceValues(t *testing.T) {
	testCompareInterfaceValues[any](t, NewV28Map[int, any](), 1, 2, []int{1}, []int{2})
	type record struct{ Fields [1]any }
	testCompareInterfaceValues(
		t,
		NewV28Map[int, record](),
		record{[1]any{1}},
		record{[1]any{2}},
		record{[1]any{[]int{1}}},
		record{[1]any{[]int{2}}},
	)
	testCompareCustomEqualOnce(t, func(opts ...func(*MapConfig)) interfaceComparableMap[any] {
		return NewV28Map[int, any](opts...)
	})
}

func TestV28MapSignedZeroKeyRepresentation(t *testing.T) {
	// Fill all lanes in one bucket so deleting +0.0 and reinserting -0.0
	// exercises the same-key tombstone reuse path.
	for _, viaCompute := range []bool{false, true} {
		m := NewV28Map[float64, int](
			WithCapacity(64),
			WithKeyHasher(func(float64, uintptr) uintptr { return 1 << 8 }),
		)
		m.Store(0, 1)
		for k := 1; k < int(v28SlotsPerBucket); k++ {
			m.Store(float64(k), k)
		}
		m.Delete(0)
		negZero := math.Copysign(0, -1)
		if viaCompute {
			m.Compute(negZero, func(e *MapEntry[float64, int]) {
				if e.Loaded() {
					t.Fatal("expected absent entry after Delete")
				}
				e.Update(42)
			})
		} else {
			m.Store(negZero, 42)
		}

		var seenNegZero bool
		m.Compute(0, func(e *MapEntry[float64, int]) {
			seenNegZero = e.Loaded() && e.Key() == 0 && math.Signbit(e.Key()) && e.Value() == 42
			e.Update(43)
		})
		if !seenNegZero {
			t.Fatalf("viaCompute=%t: Compute did not expose stored -0 key after tombstone reuse", viaCompute)
		}

		// Verify storeIn returns previous value on overwrite (matching V6Map).
		table := m.table.Load()
		key := float64(0)
		val := 44
		status, prev, loaded, _ := m.storeIn(table, &key, &val, m.hashKey(&key), false)
		if status != v28OK || !loaded || prev != 43 {
			t.Fatalf("viaCompute=%t: storeIn overwrite=(%v, %d, %t), want (v28OK, 43, true)", viaCompute, status, prev, loaded)
		}

		var keptNegZero bool
		m.Range(func(k float64, v int) bool {
			if k == 0 {
				keptNegZero = math.Signbit(k) && v == 44
			}
			return true
		})
		if !keptNegZero {
			t.Fatalf("viaCompute=%t: stored -0 key was not preserved", viaCompute)
		}
	}
}
