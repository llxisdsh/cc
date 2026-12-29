//go:build !race

package cc

import (
	"math"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func TestV6MapZeroValue(t *testing.T) {
	var m V6Map[string, int]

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

	var c V6Map[string, int]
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

func TestV6MapPublicABAStringCrashHarness(t *testing.T) {
	if os.Getenv("CC_V6_PUBLIC_ABA_STRING_CRASH_CHILD") == "1" {
		runV6MapPublicABAStringCrashChild()
		return
	}
	if os.Getenv("CC_V6_PUBLIC_ABA_STRING_CRASH") != "1" {
		t.Skip("set CC_V6_PUBLIC_ABA_STRING_CRASH=1 to run the destructive public ABA crash harness")
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestV6MapPublicABAStringCrashHarness$")
	cmd.Env = append(os.Environ(), "CC_V6_PUBLIC_ABA_STRING_CRASH_CHILD=1")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("public ABA crash was not reproduced; output:\n%s", out)
	}
}

func runV6MapPublicABAStringCrashChild() {
	const key = "aba-key"

	readers := 16
	if s := os.Getenv("CC_V6_PUBLIC_ABA_STRING_CRASH_READERS"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n <= 0 {
			os.Exit(2)
		}
		readers = n
	}
	duration := 10 * time.Second
	if s := os.Getenv("CC_V6_PUBLIC_ABA_STRING_CRASH_DURATION"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil || d <= 0 {
			os.Exit(2)
		}
		duration = d
	}

	m := NewV6Map[string, string](WithCapacity(1))
	shortInvalid := unsafe.String((*byte)(unsafe.Pointer(uintptr(1))), 1) //nolint:all
	longValid := strings.Repeat("x", 1<<20)
	m.Store(key, shortInvalid)

	stopAt := time.Now().Add(duration)
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(readers + 1)

	go func() {
		defer wg.Done()
		for !stop.Load() {
			m.Store(key, longValid)
			m.Store(key, shortInvalid)
		}
	}()

	for range readers {
		go func() {
			defer wg.Done()
			for !stop.Load() {
				v, ok := m.Load(key)
				if !ok {
					continue
				}
				if len(v) > 1024 {
					// A valid long value survives this read. A torn value with
					// shortInvalid's data pointer and longValid's length faults.
					_ = v[0]
				}
			}
		}()
	}

	for time.Now().Before(stopAt) {
		time.Sleep(10 * time.Millisecond)
	}
	stop.Store(true)
	wg.Wait()
	os.Exit(0)
}

func TestV6MapStorePointerKeyValueEscapes(t *testing.T) {
	var keyMap V6Map[*int, int]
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

	var valueMap V6Map[int, *string]
	for i := range 10 {
		value := "value_" + strconv.Itoa(i)
		valueMap.Store(i, &value)
	}
	for i := range 10 {
		got, ok := valueMap.Load(i)
		want := "value_" + strconv.Itoa(i)
		if !ok || got == nil || *got != want {
			t.Fatalf("value for key %d = (%v, %v), want %q", i, got, ok, want)
		}
	}
}

func TestV6MapBasicOperations(t *testing.T) {
	m := NewV6Map[string, int](WithCapacity(8))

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

func TestV6MapStringSemantics(t *testing.T) {
	var m V6Map[string, int]
	stored := string([]byte("same-content"))
	lookup := string([]byte("same-content"))

	m.Store(stored, 7)
	if v, ok := m.Load(lookup); !ok || v != 7 {
		t.Fatalf("Load(equal string) = (%d, %v), want (7, true)", v, ok)
	}
}

func TestV6MapBuiltInHasherKeepsFloatSemantics(t *testing.T) {
	var m V6Map[float64, int]

	m.Store(0.0, 9)
	if v, ok := m.Load(math.Copysign(0, -1)); !ok || v != 9 {
		t.Fatalf("Load(-0) = (%d, %v), want (9, true)", v, ok)
	}
}

func TestV6MapIntHashPartsAvoidsPowerOfTwoStrideClustering(t *testing.T) {
	const buckets = uintptr(1024)
	counts := make([]int, buckets)
	for i := range buckets * v6SlotsPerBucket {
		_, start := v6HashParts(i*v6SlotsPerBucket*buckets, true, buckets-1)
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

func TestV6TagStateMasks(t *testing.T) {
	for _, background := range []uint64{0, 0x0101010101010101, 0xff80fe018000ff01} {
		for lane := range uintptr(v6SlotsPerBucket) {
			for tag := range 256 {
				if tag > 1 && tag < 0x80 {
					continue
				}
				shift := lane * 8
				want := background&^(uint64(0xff)<<shift) | uint64(tag)<<shift
				if got := v6SetTag(background, lane, uint8(tag)); got != want {
					t.Fatalf("set lane %d to %#x in %#x: got %#x, want %#x", lane, tag, background, got, want)
				}
				var empty, deleted uint64
				for i := range v6SlotsPerBucket {
					marker := uint64(0x80) << (8 * i)
					switch uint8(want >> (8 * i)) {
					case v6TagEmpty:
						empty |= marker
					case v6TagDeleted:
						deleted |= marker
					}
				}
				if e, d := v6EmptyBits(want), v6DeletedBits(want); e != empty || d != deleted {
					t.Fatalf("ctrl %#x: empty/deleted = %#x/%#x, want %#x/%#x", want, e, d, empty, deleted)
				}
			}
		}
	}
}

func TestV6MapHashPartsFullTagsUseHighBit(t *testing.T) {
	const mask = uintptr(1023)
	for i := range uintptr(4096) {
		intTag, _ := v6HashParts(i, true, mask)
		if intTag&0x80 == 0 {
			t.Fatalf("int tag %#x for hash %d does not use high bit", intTag, i)
		}
		hashTag, _ := v6HashParts(i*0x9e3779b9, false, mask)
		if hashTag&0x80 == 0 {
			t.Fatalf("hash tag %#x for hash %d does not use high bit", hashTag, i)
		}
	}
}

func TestV6MapSkippedWritesDoNotPublish(t *testing.T) {
	var m V6Map[int, int]
	const key = 42

	m.Store(key, key)
	table := m.table.Load()
	keyCopy := key
	_, start := v6HashParts(m.hashKey(&keyCopy), m.intKey, table.mask)
	b := table.buckets.At(start)
	ctrl := b.state.Load()

	if actual, loaded := m.LoadOrStore(key, 99); !loaded || actual != key {
		t.Fatalf("LoadOrStore = (%d, %v), want (%d, true)", actual, loaded, key)
	}
	if got := b.state.Load(); got != ctrl {
		t.Fatalf("LoadOrStore bumped ctrl: got %#x, want %#x", got, ctrl)
	}
	if previous, loaded := m.LoadAndUpdate(key, key); !loaded || previous != key {
		t.Fatalf("LoadAndUpdate = (%d, %v), want (%d, true)", previous, loaded, key)
	}
	if got := b.state.Load(); got != ctrl {
		t.Fatalf("LoadAndUpdate bumped ctrl: got %#x, want %#x", got, ctrl)
	}
	m.Store(key, key)
	if got := b.state.Load(); got != ctrl {
		t.Fatalf("Store bumped ctrl: got %#x, want %#x", got, ctrl)
	}
	if m.CompareAndSwap(key, key+1, key+2) {
		t.Fatal("CompareAndSwap with mismatched old succeeded")
	}
	if got := b.state.Load(); got != ctrl {
		t.Fatalf("failed CompareAndSwap bumped ctrl: got %#x, want %#x", got, ctrl)
	}
	if !m.CompareAndSwap(key, key, key) {
		t.Fatal("CompareAndSwap with equal old/new failed")
	}
	if value, ok := m.Load(key); !ok || value != key {
		t.Fatalf("Load after same-value CompareAndSwap = (%d, %v), want (%d, true)", value, ok, key)
	}
	ctrl = b.state.Load()
	if m.CompareAndDelete(key, key+1) {
		t.Fatal("CompareAndDelete with mismatched old succeeded")
	}
	if got := b.state.Load(); got != ctrl {
		t.Fatalf("failed CompareAndDelete bumped ctrl: got %#x, want %#x", got, ctrl)
	}
}

func TestV6MapLoadAndUpdateDoesNotInsert(t *testing.T) {
	var m V6Map[int, int]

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

func TestV6MapComputeInsertDelete(t *testing.T) {
	m := NewV6Map[string, int]()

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

func TestV6MapDeleteCompactsOnResize(t *testing.T) {
	m := NewV6Map[int, int](WithCapacity(64))
	for i := range 64 {
		m.Store(i, i)
	}
	for i := range 48 {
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

func TestV6MapSameKeyTombstoneReuse(t *testing.T) {
	if !v6EnableSameKeyTombstoneReuse {
		t.Skip("same-key tombstone reuse disabled")
	}
	m := NewV6Map[int, int](
		WithCapacity(8),
		WithKeyHasher(func(int, uintptr) uintptr { return 0 }),
	)

	for i := range v6SlotsPerBucket {
		m.Store(i, i*10)
	}
	before := m.stats()
	if before.Live != v6SlotsPerBucket || before.Occupied != v6SlotsPerBucket || before.Tombstones != 0 {
		t.Fatalf("stats before delete = %+v, want live=%d occupied=%d tombstones=0", before, v6SlotsPerBucket, v6SlotsPerBucket)
	}
	if empty := v6EmptyBits(m.table.Load().buckets.At(0).state.Load()); empty != 0 {
		t.Fatalf("test bucket has empty lanes before delete: %#x", empty)
	}

	const key = 1
	if prev, ok := m.LoadAndDelete(key); !ok || prev != 10 {
		t.Fatalf("LoadAndDelete = (%d, %v), want (10, true)", prev, ok)
	}
	if empty := v6EmptyBits(m.table.Load().buckets.At(0).state.Load()); empty != 0 {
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

func TestV6MapDifferentKeyTombstoneReuse(t *testing.T) {
	if !v6EnableTerminalTombstoneReuse {
		t.Skip("terminal tombstone reuse disabled")
	}
	m := NewV6Map[int, int](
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

func BenchmarkV6MapDifferentKeyTombstoneChurn(b *testing.B) {
	if !v6EnableTerminalTombstoneReuse {
		b.Skip("terminal tombstone reuse disabled")
	}
	const bucketCount = 1024
	m := NewV6Map[int, int](
		WithCapacity(bucketCount*2),
		WithKeyHasher(func(key int, _ uintptr) uintptr {
			bucket := key & (bucketCount - 1)
			tag := (key / bucketCount) & ((1 << h2Bits) - 1)
			return uintptr(bucket<<h2Bits) | uintptr(tag)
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

func TestV6MapStoreReusesHashAfterResizeHelp(t *testing.T) {
	var hashCalls atomic.Int32
	m := NewV6Map[int, int](
		WithCapacity(1),
		WithKeyHasher(func(key int, seed uintptr) uintptr {
			hashCalls.Add(1)
			return uintptr(key)
		}),
	)
	old := m.table.Load()
	old.nextTable.Store(newV6Table[int, int](old.bucketLen() << 1))

	m.Store(7, 70)
	if got := hashCalls.Load(); got != 1 {
		t.Fatalf("Store hash calls after resize help = %d, want 1", got)
	}

	hashCalls.Store(0)
	if v, ok := m.Load(7); !ok || v != 70 {
		t.Fatalf("Load after resize help = (%d, %v), want (70, true)", v, ok)
	}
}

func TestV6MapRangeSnapshotDoesNotRepeatBucketAfterMutation(t *testing.T) {
	m := NewV6Map[int, int](
		WithCapacity(8),
		WithKeyHasher(func(int, uintptr) uintptr { return 0 }),
	)
	for i := range 3 {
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

	for i := range 3 {
		if seen[i] != 1 {
			t.Fatalf("Range yielded key %d %d times, want once; seen=%v", i, seen[i], seen)
		}
	}
}

func TestV6MapConcurrentInsertLoad(t *testing.T) {
	const n = 4096
	m := NewV6Map[int, int](WithCapacity(n))

	var wg sync.WaitGroup
	for g := range 8 {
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
	for i := range n {
		v, ok := m.Load(i)
		if !ok || v != i+1 {
			t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", i, v, ok, i+1)
		}
	}
}

func TestV6MapConcurrentResize(t *testing.T) {
	const n = 8192
	m := NewV6Map[int, int](WithCapacity(1))

	var wg sync.WaitGroup
	for g := range 16 {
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
	for i := range n {
		v, ok := m.Load(i)
		if !ok || v != i+1 {
			t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", i, v, ok, i+1)
		}
	}
}

func TestV6MapStringResize(t *testing.T) {
	const n = 3000
	m := NewV6Map[string, int]()
	for i := range n {
		m.Store(strconv.Itoa(i), i)
	}
	for i := range n {
		v, ok := m.Load(strconv.Itoa(i))
		if !ok || v != i {
			t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", i, v, ok, i)
		}
	}
}

func TestV6MapLongProbeLimitSurvivesResizeBadHash(t *testing.T) {
	const n = v6SlotsPerBucket*64*3 + 1
	m := NewV6Map[int, int](
		WithCapacity(1),
		WithKeyHasher(func(int, uintptr) uintptr { return 0 }),
	)

	for i := range n {
		m.Store(i, i+1)
	}
	for i := range n {
		v, ok := m.Load(i)
		if !ok || v != i+1 {
			t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", i, v, ok, i+1)
		}
	}

	table := m.table.Load()
	if table.probeLimit <= uintptr(64) {
		t.Fatalf("probeLimit = %d, want > baseline %d", table.probeLimit, 64)
	}
}

func TestV6MapLoadOrStoreFn(t *testing.T) {
	var m V6Map[string, int]

	calls := 0
	if actual, loaded := m.LoadOrStoreFn("a", func() int { calls++; return 1 }); loaded || actual != 1 {
		t.Fatalf("LoadOrStoreFn insert = (%d, %v), want (1, false)", actual, loaded)
	}
	if calls != 1 {
		t.Fatalf("valueFn calls on insert = %d, want 1", calls)
	}
	if actual, loaded := m.LoadOrStoreFn("a", func() int { calls++; return 2 }); !loaded || actual != 1 {
		t.Fatalf("LoadOrStoreFn hit = (%d, %v), want (1, true)", actual, loaded)
	}
	if calls != 1 {
		t.Fatalf("valueFn calls on hit = %d, want 1 (not invoked)", calls)
	}
}

func TestV6MapLoadOrStoreFnConcurrentUnique(t *testing.T) {
	const n = 512
	m := NewV6Map[int, int]()
	var stores atomic.Int32

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range n {
				m.LoadOrStoreFn(i, func() int {
					stores.Add(1)
					return i + 1
				})
			}
		}()
	}
	wg.Wait()

	// valueFn may be invoked more than once under contention, but exactly one
	// result wins per key and every key must be present.
	for i := range n {
		if v, ok := m.Load(i); !ok || v != i+1 {
			t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", i, v, ok, i+1)
		}
	}
	if got := int(stores.Load()); got < n {
		t.Fatalf("valueFn invocations = %d, want >= %d", got, n)
	}
}

func TestV6MapSwap(t *testing.T) {
	m := NewV6Map[string, int]()

	if previous, loaded := m.Swap("a", 1); loaded || previous != 0 {
		t.Fatalf("Swap miss = (%d, %v), want (0, false)", previous, loaded)
	}
	if v, ok := m.Load("a"); !ok || v != 1 {
		t.Fatalf("Load after Swap insert = (%d, %v), want (1, true)", v, ok)
	}
	if previous, loaded := m.Swap("a", 2); !loaded || previous != 1 {
		t.Fatalf("Swap hit = (%d, %v), want (1, true)", previous, loaded)
	}
	if v, ok := m.Load("a"); !ok || v != 2 {
		t.Fatalf("Load after Swap update = (%d, %v), want (2, true)", v, ok)
	}

	m.Delete("a")
	if previous, loaded := m.Swap("a", 3); loaded || previous != 0 {
		t.Fatalf("Swap on tombstone = (%d, %v), want (0, false)", previous, loaded)
	}
	if v, ok := m.Load("a"); !ok || v != 3 {
		t.Fatalf("Load after tombstone Swap = (%d, %v), want (3, true)", v, ok)
	}
}

func TestV6MapSwapDedupsWithCustomEquality(t *testing.T) {
	// Swap should follow the same value dedup rule as Store/LoadAndUpdate.
	m := NewV6Map[string, int](WithValueEqual(func(int, int) bool { return true }))

	m.Store("a", 1)
	if previous, loaded := m.Swap("a", 2); !loaded || previous != 1 {
		t.Fatalf("Swap = (%d, %v), want (1, true)", previous, loaded)
	}
	if v, ok := m.Load("a"); !ok || v != 1 {
		t.Fatalf("Load after deduped Swap = (%d, %v), want (1, true)", v, ok)
	}
}

func TestV6MapCompareAndSwapStoresDespiteCustomEquality(t *testing.T) {
	// CompareAndSwap should match Map: once old matches according to EqualFunc,
	// it replaces the value with new even if EqualFunc also considers new equal.
	m := NewV6Map[string, int](WithValueEqual(func(int, int) bool { return true }))

	m.Store("a", 1)
	if !m.CompareAndSwap("a", 99, 2) {
		t.Fatal("CompareAndSwap should succeed with custom equality")
	}
	if v, ok := m.Load("a"); !ok || v != 2 {
		t.Fatalf("Load after CompareAndSwap = (%d, %v), want (2, true)", v, ok)
	}
}

func TestV6MapToMap(t *testing.T) {
	m := NewV6Map[int, int]()
	const n = 100
	for i := range n {
		m.Store(i, i*10)
	}

	full := m.ToMap()
	if len(full) != n {
		t.Fatalf("ToMap len = %d, want %d", len(full), n)
	}
	for i := range n {
		if full[i] != i*10 {
			t.Fatalf("ToMap[%d] = %d, want %d", i, full[i], i*10)
		}
	}
	// Parity with FlatMap/Map: limit <= 0 returns an empty map.
	if got := m.ToMap(-1); len(got) != 0 {
		t.Fatalf("ToMap(-1) len = %d, want 0", len(got))
	}
	if got := m.ToMap(0); len(got) != 0 {
		t.Fatalf("ToMap(0) len = %d, want 0", len(got))
	}
	if got := m.ToMap(7); len(got) != 7 {
		t.Fatalf("ToMap(7) len = %d, want 7", len(got))
	}

	var empty V6Map[int, int]
	if got := empty.ToMap(); len(got) != 0 {
		t.Fatalf("zero-value ToMap len = %d, want 0", len(got))
	}
}

func TestV6MapUpdatesKeepStoredKey(t *testing.T) {
	var m V6Map[float64, *int]
	var values [5]int
	m.Store(math.Copysign(0, -1), &values[0])
	m.Store(0, &values[1])
	if old, ok := m.LoadAndUpdate(0, &values[2]); !ok || old != &values[1] {
		t.Fatalf("LoadAndUpdate = (%p, %t), want (%p, true)", old, ok, &values[1])
	}
	m.Compute(0, func(e *MapEntry[float64, *int]) {
		if !math.Signbit(e.Key()) || e.Value() != &values[2] {
			t.Error("Compute lost the stored key or value")
		}
		e.Update(&values[3])
	})
	m.ComputeRange(func(e *MapEntry[float64, *int]) bool {
		if !math.Signbit(e.Key()) || e.Value() != &values[3] {
			t.Error("ComputeRange lost the stored key or value")
		}
		e.Update(&values[4])
		return true
	})
	if v, ok := m.Load(0); !ok || v != &values[4] {
		t.Fatalf("Load = (%p, %t), want (%p, true)", v, ok, &values[4])
	}
}

func TestV6MapComputeRangeReinsertedKey(t *testing.T) {
	// Full buckets reuse a matching tombstone before probing further.
	for _, useCompute := range []bool{false, true} {
		m := NewV6Map[float64, int](WithKeyHasher(func(float64, uintptr) uintptr { return 0 }))
		for k := range v6SlotsPerBucket {
			m.Store(float64(k), k)
		}
		m.Delete(0)
		key := math.Copysign(0, -1)
		if useCompute {
			m.Compute(key, func(e *MapEntry[float64, int]) { e.Update(42) })
		} else {
			m.Store(key, 42)
		}
		found := false
		m.ComputeRange(func(e *MapEntry[float64, int]) bool {
			if e.Key() == 0 {
				found = math.Signbit(e.Key()) && e.Value() == 42
			}
			return true
		})
		if !found {
			t.Errorf("useCompute=%t: missing reinserted (-0, 42)", useCompute)
		}
	}
}

func TestV6MapComputeRangeResizeProcessesRemainingOnce(t *testing.T) {
	const n = 64
	for _, mode := range []string{"grow", "shrink", "compact"} {
		t.Run(mode, func(t *testing.T) {
			m := NewV6Map[int, int](WithCapacity(512), WithKeyHasher(func(k int, _ uintptr) uintptr {
				return uintptr(k%2) * 64 << h2Bits
			}))
			if mode == "shrink" {
				m.Grow(4096)
			}
			for k := range n {
				m.Store(k, k)
			}
			old := m.table.Load()
			done := make(chan struct{})
			helped := make(chan struct{})
			calls := 0
			m.ComputeRange(func(e *MapEntry[int, int]) bool {
				calls++
				e.Update(e.Value() + 1)
				if calls == 1 {
					go func() {
						switch mode {
						case "shrink":
							m.Shrink()
						case "compact":
							m.tryResizeLen(old, old.bucketLen())
						default:
							m.Grow(4096)
						}
						close(done)
					}()
					waitForCondition(t, func() bool {
						if mode == "shrink" {
							return old.allocating.Load() != 0
						}
						if old.nextTable.Load() == nil {
							return false
						}
						if old.copyIdx.Load() == 1 {
							go func() {
								m.helpResize(old)
								close(helped)
							}()
							waitForCondition(t, func() bool { return old.copyIdx.Load() > 1 })
						}
						return old.buckets.At(64).state.Load()&v6FrozenMask != 0
					})
				}
				return true
			})
			<-done
			if mode != "shrink" {
				<-helped
			}
			if calls != n {
				t.Fatalf("mode=%s: calls=%d, want %d", mode, calls, n)
			}
			for k := range n {
				if v, ok := m.Load(k); !ok || v != k+1 {
					t.Fatalf("mode=%s: Load(%d)=(%d, %t), want (%d, true)", mode, k, v, ok, k+1)
				}
			}
		})
	}
}

func TestV6MapComputeRangeResumesAfterRebuild(t *testing.T) {
	m := NewV6Map[int, int](WithKeyHasher(func(k int, _ uintptr) uintptr { return uintptr(k) << h2Bits }))
	m.Store(0, 0)
	m.Store(1, 0)
	entered, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		m.ComputeRange(func(e *MapEntry[int, int]) bool {
			if e.Key() == 0 && e.Value() == 0 {
				close(entered)
				<-resume
			}
			e.Update(e.Value() + 1)
			return true
		})
		close(done)
	}()
	<-entered
	m.Rebuild(func(r *MapRebuild[int, int]) {
		rs := m.rs.Load()
		close(resume)
		waitForCondition(t, func() bool { return rs.latch.state.Load() >= latchOneWaiter })
		r.Store(1, 41)
	})
	<-done
	first, _ := m.Load(0)
	second, _ := m.Load(1)
	if first != 1 || second != 42 {
		t.Fatalf("values after Rebuild = (%d, %d), want (1, 42)", first, second)
	}
}

func TestV6MapComputeRangeRemainingDeleteClearAndAutoShrink(t *testing.T) {
	m := NewV6Map[float64, int](WithAutoShrink(), WithKeyHasher(func(k float64, _ uintptr) uintptr {
		return uintptr(int(k)+1) << h2Bits
	}))
	m.Store(0, 1)
	m.Store(1, 2)
	m.Store(2, 3)
	m.Store(math.NaN(), 9)
	old := m.table.Load()
	m.Grow(2048)
	m.Delete(1)
	m.Delete(0)
	m.Store(math.Copysign(0, -1), 77)

	seen := map[float64]int{}
	m.computeRangeRemaining(old, 0, func(e *MapEntry[float64, int]) bool {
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
	}, false, false)
	if len(seen) != 2 || seen[0] != 1 || seen[2] != 1 {
		t.Fatalf("unexpected seen counts: %v", seen)
	}
	if v, ok := m.Load(0); !ok || v != 78 {
		t.Fatalf("Load(0)=(%d, %t), want (78, true)", v, ok)
	}
	if got := m.table.Load().bucketLen(); got != m.minLen {
		t.Fatalf("expected auto-shrink to minLen=%d, got %d", m.minLen, got)
	}

	// Early stop with deletion should still auto-shrink.
	m.Grow(2048)
	m.Store(1, 10)
	calls := 0
	m.computeRangeRemaining(old, 0, func(e *MapEntry[float64, int]) bool {
		calls++
		e.Delete()
		return false
	}, false, false)
	if calls != 1 {
		t.Fatalf("early stop calls=%d, want 1", calls)
	}
	if got := m.table.Load().bucketLen(); got != m.minLen {
		t.Fatalf("early stop expected shrink to minLen=%d, got %d", m.minLen, got)
	}

	// After Clear, remaining scan must invoke zero callbacks.
	m.Clear()
	m.computeRangeRemaining(old, 0, func(*MapEntry[float64, int]) bool {
		t.Fatal("unexpected callback after Clear")
		return false
	}, false, false)
}

func TestV6MapComputeRange(t *testing.T) {
	m := NewV6Map[int, int]()
	const n = 64
	for i := range n {
		m.Store(i, i)
	}

	// Read-only pass observes every entry exactly once.
	seen := map[int]int{}
	m.ComputeRange(func(e *MapEntry[int, int]) bool {
		if !e.Loaded() {
			t.Fatal("ComputeRange yielded unloaded entry")
		}
		seen[e.Key()]++
		return true
	})
	if len(seen) != n {
		t.Fatalf("ComputeRange visited %d keys, want %d", len(seen), n)
	}
	for k, c := range seen {
		if c != 1 {
			t.Fatalf("key %d visited %d times, want 1", k, c)
		}
	}

	// Update all even keys, delete all odd keys.
	m.ComputeRange(func(e *MapEntry[int, int]) bool {
		if e.Key()%2 == 0 {
			e.Update(e.Value() + 1000)
		} else {
			e.Delete()
		}
		return true
	})
	if got := m.Size(); got != n/2 {
		t.Fatalf("Size after ComputeRange = %d, want %d", got, n/2)
	}
	for i := range n {
		v, ok := m.Load(i)
		if i%2 == 0 {
			if !ok || v != i+1000 {
				t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", i, v, ok, i+1000)
			}
		} else if ok {
			t.Fatalf("deleted key %d still present with %d", i, v)
		}
	}

	// Early stop.
	visited := 0
	m.ComputeRange(func(e *MapEntry[int, int]) bool {
		visited++
		return false
	})
	if visited != 1 {
		t.Fatalf("early-stop visited %d entries, want 1", visited)
	}

	var empty V6Map[int, int]
	empty.ComputeRange(func(e *MapEntry[int, int]) bool {
		t.Fatal("zero-value ComputeRange yielded an entry")
		return false
	})
}

func TestV6MapEntries(t *testing.T) {
	m := NewV6Map[int, int]()
	for i := range 16 {
		m.Store(i, i)
	}
	count := 0
	for e := range m.Entries() {
		if !e.Loaded() {
			t.Fatal("Entries yielded unloaded entry")
		}
		if e.Key() == 3 {
			e.Delete()
		}
		count++
	}
	if count != 16 {
		t.Fatalf("Entries visited %d, want 16", count)
	}
	if _, ok := m.Load(3); ok {
		t.Fatal("Entries Delete did not remove key")
	}
	if got := m.Size(); got != 15 {
		t.Fatalf("Size = %d, want 15", got)
	}
}

func TestV6MapComputeRangeConcurrentWriters(t *testing.T) {
	const n = 4096
	m := NewV6Map[int, int](WithCapacity(n))
	for i := range n {
		m.Store(i, 0)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			i := g
			for {
				select {
				case <-stop:
					return
				default:
				}
				m.Store(n+i, i)
				m.Delete(n + i)
				i += 4
				if i > 4*n {
					i = g
				}
			}
		}()
	}

	for range 8 {
		visited := 0
		m.ComputeRange(func(e *MapEntry[int, int]) bool {
			if e.Key() < n {
				e.Update(e.Value() + 1)
			}
			visited++
			return true
		})
		if visited < n/2 {
			t.Fatalf("ComputeRange visited only %d entries", visited)
		}
	}
	close(stop)
	wg.Wait()

	// Every completed pass visits each persistent key at least once; resize
	// restarts may re-visit (weakly consistent), so 8 is a lower bound.
	for i := range n {
		v, ok := m.Load(i)
		if !ok || v < 8 {
			t.Fatalf("Load(%d) = (%d, %v), want >= 8", i, v, ok)
		}
	}
}

func TestV6MapGrowAvoidsResize(t *testing.T) {
	const n = 10_000
	m := NewV6Map[int, int]()
	m.Grow(n)
	table := m.table.Load()
	if table == nil {
		t.Fatal("table is nil after Grow")
	}
	for i := range n {
		m.Store(i, i)
	}
	if got := m.table.Load(); got != table {
		t.Fatalf("table replaced during inserts after Grow(%d)", n)
	}
	if got := m.Size(); got != n {
		t.Fatalf("Size = %d, want %d", got, n)
	}

	// Growing within existing capacity is a no-op.
	before := m.table.Load()
	m.Grow(1)
	if got := m.table.Load(); got != before {
		t.Fatal("Grow within capacity replaced the table")
	}
	m.Grow(-5)
	m.Grow(0)
}

func TestV6MapShrink(t *testing.T) {
	const n = 10_000
	m := NewV6Map[int, int]()
	for i := range n {
		m.Store(i, i)
	}
	for i := range n {
		if i >= 64 {
			m.Delete(i)
		}
	}
	m.Shrink()
	table := m.table.Load()
	// Explicit Shrink does not keep the automatic compaction reserve.
	if table.bucketLen() != m.minLen {
		t.Fatalf("Shrink kept bucketLen %d, want %d", table.bucketLen(), m.minLen)
	}
	if got := m.Size(); got != 64 {
		t.Fatalf("Size after Shrink = %d, want 64", got)
	}
	for i := range 64 {
		if v, ok := m.Load(i); !ok || v != i {
			t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", i, v, ok, i)
		}
	}
	if stats := m.stats(); stats.Tombstones != 0 {
		t.Fatalf("Shrink left %d tombstones, want 0 (compacted)", stats.Tombstones)
	}

	// Shrink never goes below the configured capacity.
	c := NewV6Map[int, int](WithCapacity(4096))
	c.Store(1, 1)
	before := c.table.Load().bucketLen()
	c.Shrink()
	if got := c.table.Load().bucketLen(); got != before {
		t.Fatalf("Shrink went below WithCapacity: %d -> %d", before, got)
	}

	var empty V6Map[int, int]
	empty.Shrink()
}

func TestV6MapGrowShrinkConcurrentDataIntegrity(t *testing.T) {
	const n = 4096
	m := NewV6Map[int, int]()
	for i := range n {
		m.Store(i, i)
	}

	var resizers sync.WaitGroup
	stop := make(chan struct{})
	for range 2 {
		resizers.Add(1)
		go func() {
			defer resizers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				m.Grow(n * 4)
				m.Shrink()
			}
		}()
	}
	var writers sync.WaitGroup
	for g := range 4 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for i := range 1000 {
				k := n + g*1000 + i
				m.Store(k, k)
				if v, ok := m.Load(k); !ok || v != k {
					t.Errorf("Load(%d) = (%d, %v) during resize churn", k, v, ok)
					return
				}
				m.Delete(k)
			}
		}()
	}
	writers.Wait()
	close(stop)
	resizers.Wait()

	if got := m.Size(); got != n {
		t.Fatalf("Size = %d, want %d", got, n)
	}
	for i := range n {
		if v, ok := m.Load(i); !ok || v != i {
			t.Fatalf("Load(%d) = (%d, %v), want (%d, true)", i, v, ok, i)
		}
	}
}

func TestV6MapCloneTo(t *testing.T) {
	src := NewV6Map[string, int](
		WithAutoShrink(),
		WithKeyHasher(func(key string, seed uintptr) uintptr {
			return uintptr(len(key)) * 31
		}),
	)
	const n = 500
	for i := range n {
		src.Store(strconv.Itoa(i), i)
	}

	clone := NewV6Map[string, int]()
	clone.Store("stale", 999)
	src.CloneTo(clone)

	if _, ok := clone.Load("stale"); ok {
		t.Fatal("CloneTo did not clear destination")
	}
	if got := clone.Size(); got != n {
		t.Fatalf("clone Size = %d, want %d", got, n)
	}
	for i := range n {
		if v, ok := clone.Load(strconv.Itoa(i)); !ok || v != i {
			t.Fatalf("clone Load(%d) = (%d, %v), want (%d, true)", i, v, ok, i)
		}
	}
	if clone.seed != src.seed || clone.minLen != src.minLen || clone.intKey != src.intKey || !clone.shrinkOn {
		t.Fatal("CloneTo did not copy configuration")
	}

	// Cloning into a zero-value destination.
	var fresh V6Map[string, int]
	src.CloneTo(&fresh)
	if got := fresh.Size(); got != n {
		t.Fatalf("zero-value clone Size = %d, want %d", got, n)
	}

	// Cloning an empty source empties the destination.
	empty := NewV6Map[string, int]()
	empty.CloneTo(clone)
	if clone.shrinkOn {
		t.Fatal("CloneTo retained the destination's WithAutoShrink option")
	}
	if got := clone.Size(); got != 0 {
		t.Fatalf("clone of empty source Size = %d, want 0", got)
	}
}

func TestV6MapRebuildOperations(t *testing.T) {
	m := NewV6Map[int, int]()
	for i := range 32 {
		m.Store(i, i)
	}

	m.Rebuild(func(r *MapRebuild[int, int]) {
		if v, ok := r.Load(5); !ok || v != 5 {
			t.Fatalf("rebuild Load(5) = (%d, %v), want (5, true)", v, ok)
		}
		r.Store(100, 100)
		if previous, loaded := r.Swap(100, 101); !loaded || previous != 100 {
			t.Fatalf("rebuild Swap = (%d, %v), want (100, true)", previous, loaded)
		}
		if actual, loaded := r.LoadOrStore(101, 1); loaded || actual != 1 {
			t.Fatalf("rebuild LoadOrStore = (%d, %v), want (1, false)", actual, loaded)
		}
		if previous, loaded := r.LoadAndDelete(0); !loaded || previous != 0 {
			t.Fatalf("rebuild LoadAndDelete = (%d, %v), want (0, true)", previous, loaded)
		}
		r.Delete(1)
		r.ComputeRange(func(e *MapEntry[int, int]) bool {
			if e.Key() == 2 {
				e.Update(2000)
			}
			return true
		})
		count := 0
		for range r.Entries() {
			count++
		}
		if got := r.Size(); got != count || got != 32 {
			t.Fatalf("rebuild Size = %d, Entries count = %d, want 32", got, count)
		}
		if got := len(r.ToMap()); got != 32 {
			t.Fatalf("rebuild ToMap len = %d, want 32", got)
		}
	})

	if _, ok := m.Load(0); ok {
		t.Fatal("rebuild LoadAndDelete did not remove key 0")
	}
	if _, ok := m.Load(1); ok {
		t.Fatal("rebuild Delete did not remove key 1")
	}
	if v, ok := m.Load(2); !ok || v != 2000 {
		t.Fatalf("rebuild ComputeRange update: Load(2) = (%d, %v), want (2000, true)", v, ok)
	}
	if v, ok := m.Load(100); !ok || v != 101 {
		t.Fatalf("rebuild Store/Swap: Load(100) = (%d, %v), want (101, true)", v, ok)
	}
}

func TestV6MapRebuildBlocksWritersAllowsReaders(t *testing.T) {
	m := NewV6Map[int, int]()
	m.Store(1, 1)

	inRebuild := make(chan struct{})
	release := make(chan struct{})
	rebuildDone := make(chan struct{})
	go func() {
		m.Rebuild(func(r *MapRebuild[int, int]) {
			close(inRebuild)
			<-release
		})
		close(rebuildDone)
	}()
	<-inRebuild

	writes := make(chan struct{}, 4)
	writeOps := []func(){
		func() { m.Store(2, 2) },
		func() { m.Delete(1) },
		func() { m.Compute(3, func(e *MapEntry[int, int]) { e.Update(3) }) },
		func() { m.Swap(4, 4) },
	}
	for _, op := range writeOps {
		go func() {
			op()
			writes <- struct{}{}
		}()
	}
	select {
	case <-writes:
		t.Fatal("a writer completed during rebuild")
	case <-time.After(100 * time.Millisecond):
	}

	// Readers proceed during rebuild.
	if v, ok := m.Load(1); !ok || v != 1 {
		t.Fatalf("Load during rebuild = (%d, %v), want (1, true)", v, ok)
	}
	if got := m.Size(); got != 1 {
		t.Fatalf("Size during rebuild = %d, want 1", got)
	}

	close(release)
	<-rebuildDone
	for range writeOps {
		select {
		case <-writes:
		case <-time.After(2 * time.Second):
			t.Fatal("writer did not complete after rebuild ended")
		}
	}
	if v, ok := m.Load(2); !ok || v != 2 {
		t.Fatalf("Load(2) after rebuild = (%d, %v), want (2, true)", v, ok)
	}
	if _, ok := m.Load(1); ok {
		t.Fatal("Delete(1) blocked during rebuild was lost afterwards")
	}
}

func TestV6MapClearDuringConcurrentWrites(t *testing.T) {
	m := NewV6Map[int, int]()
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 2000 {
				m.Store(g*2000+i, i)
			}
		}()
	}
	for range 8 {
		m.Clear()
	}
	wg.Wait()
	m.Clear()
	if got := m.Size(); got != 0 {
		t.Fatalf("Size after final Clear = %d, want 0", got)
	}
	count := 0
	m.Range(func(int, int) bool {
		count++
		return true
	})
	if count != 0 {
		t.Fatalf("Range after final Clear yielded %d entries, want 0", count)
	}
}

// The first eight words hold the probe fields, the resize pointer and the
// counter base/mask. Check offsets without assuming heap cache-line alignment.
func checkProbeTableLayout(t *testing.T, size, wordFields, next, counterMask, copyIdx uintptr) {
	t.Helper()
	const prefix = 8 * pointerSize
	// chunks, allocating, copyIdx and copyDone are 32-bit on every platform.
	wantSize := wordFields*pointerSize + 4*unsafe.Sizeof(uint32(0))
	if size != wantSize || next >= prefix || counterMask+pointerSize > prefix || copyIdx < next+prefix {
		t.Fatalf("table size=%d (want %d) nextTable=%d size.mask=%d copyIdx=%d (hot prefix %d bytes)", size, wantSize, next, counterMask, copyIdx, prefix)
	}
}

func TestV6MapBucketAndEntryLayout(t *testing.T) {
	size := unsafe.Sizeof(v6Bucket{})
	if size != 8 {
		t.Fatalf("bucket size = %d, want 8", size)
	}
	table := newV6Table[int, int](v6MinBuckets)
	checkProbeTableLayout(t, unsafe.Sizeof(*table), 13, unsafe.Offsetof(table.nextTable),
		unsafe.Offsetof(table.size)+unsafe.Offsetof(table.size.mask), unsafe.Offsetof(table.copyIdx))
	bucketBase := uintptr(unsafe.Pointer(table.buckets.At(0)))
	if uintptr(unsafe.Pointer(table.buckets.At(1)))-bucketBase != size {
		t.Fatal("bucket stride mismatch")
	}
	entryBase := uintptr(unsafe.Pointer(table.entries.At(0)))
	align := unsafe.Alignof(v6Entry[int, int]{})
	if entryBase&(uintptr(align)-1) != 0 {
		t.Fatalf("entry base = %#x, want %d-byte aligned", entryBase, align)
	}
}

func TestV6MapFrozenBucketRemainsReadable(t *testing.T) {
	m := NewFlatMap[int, int](WithKeyHasher(func(int, uintptr) uintptr { return 0 }))
	m.Store(1, 11)
	m.Store(2, 22)
	m.Delete(2)
	b := m.table.Load().buckets.At(0)
	before := b.state.Load()
	tags := v6FreezeAndLoadTags(b)
	frozen := b.state.Load()
	if tags&v6TagMask != before&v6TagMask || frozen&(v6FrozenMask|v6WritingMask) != v6FrozenMask {
		t.Fatalf("freeze: before=%#x returned=%#x frozen=%#x", before, tags, frozen)
	}
	if _, status := v6BeginWriteWithCtrl(b, before); status == v6OK {
		t.Fatal("writer acquired a frozen bucket using its pre-freeze snapshot")
	}
	if v, ok := m.Load(1); !ok || v != 11 {
		t.Fatalf("Load(1) after freeze = (%d, %t)", v, ok)
	}
	if _, ok := m.Load(2); ok {
		t.Fatal("deleted key reappeared after freeze")
	}
}

func TestV6MapShrinkWithInFlightInserts(t *testing.T) {
	for _, mode := range []string{"manual", "compaction", "delete"} {
		t.Run(mode, func(t *testing.T) { testV6InFlightInserts(t, mode) })
	}
}

func testV6InFlightInserts(t *testing.T, mode string) {
	t.Helper()
	m := NewFlatMap[int, int](WithAutoShrink(),
		WithKeyHasher(func(k int, _ uintptr) uintptr { return uintptr(k) << 7 }))
	m.Grow(8192)
	old := m.table.Load()
	// One more insert than a minimum-sized table can physically hold.
	const keys = v6MinBuckets*v6SlotsPerBucket + 1
	resume := make(chan struct{})
	var entered, writers sync.WaitGroup
	entered.Add(keys)
	writers.Add(keys)
	for k := range keys {
		go func() {
			defer writers.Done()
			m.Compute(k, func(e *MapEntry[int, int]) {
				entered.Done()
				<-resume
				e.Update(k + 1)
			})
		}()
	}
	entered.Wait()
	done := make(chan struct{})
	go func() {
		switch mode {
		case "delete":
			m.shrinkIfNeeded(old)
		case "compaction":
			m.tryResize(old, 0)
		default:
			m.Shrink()
		}
		close(done)
	}()
	waitForCondition(t, func() bool { return old.allocating.Load() != 0 })
	close(resume)
	writers.Wait()
	<-done
	if got := m.table.Load().bucketLen(); got >= old.bucketLen() {
		t.Fatalf("expected shrink: %d -> %d", old.bucketLen(), got)
	}
	for k := range keys {
		if v, ok := m.Load(k); !ok || v != k+1 {
			t.Fatalf("after shrink, Load(%d)=(%d, %v)", k, v, ok)
		}
	}
	if got := m.Size(); got != keys {
		t.Fatalf("after shrink, Size=%d, want %d", got, keys)
	}
}

func TestV6MapComputeRangeAutoShrink(t *testing.T) {
	m := NewV6Map[int, int](WithAutoShrink(), WithCapacity(512))
	m.Grow(8192)
	old := m.table.Load()
	for k := range 64 {
		m.Store(k, k)
	}
	m.ComputeRange(func(e *MapEntry[int, int]) bool { e.Update(42); return true })
	m.Rebuild(func(r *MapRebuild[int, int]) {
		left := 64
		r.ComputeRange(func(e *MapEntry[int, int]) bool {
			e.Delete()
			left--
			return left > 2
		})
	})
	if m.table.Load() != old || m.Size() != 2 {
		t.Fatal("update or Rebuild changed capacity or left unexpected entries")
	}
	m.ComputeRange(func(e *MapEntry[int, int]) bool { e.Delete(); return false })
	if m.Size() != 1 || m.table.Load().bucketLen() != m.minLen {
		t.Fatalf("after early stop: size=%d buckets=%d, want 1 and %d", m.Size(), m.table.Load().bucketLen(), m.minLen)
	}
	m.Grow(8192)
	m.ComputeRange(func(e *MapEntry[int, int]) bool { e.Delete(); return true })
	if m.Size() != 0 || m.table.Load().bucketLen() != m.minLen {
		t.Fatal("deleting the last entry did not restore the configured minimum")
	}
}

func TestV6MapComputeRangePreservesGrow(t *testing.T) {
	m := NewV6Map[int, int](WithAutoShrink())
	m.Store(1, 1)
	m.Store(2, 2)
	old := m.table.Load()
	done := make(chan struct{})
	m.ComputeRange(func(e *MapEntry[int, int]) bool {
		if e.Key() == 1 {
			e.Delete()
			// The copier cannot freeze this bucket until the callback returns.
			go func() {
				m.Grow(8192)
				close(done)
			}()
			waitForCondition(t, func() bool { return old.nextTable.Load() != nil })
		}
		return true
	})
	<-done
	if m.table.Load().bucketLen() < v6CalcBucketLen(8193) || m.Size() != 1 {
		t.Fatal("a deletion on the old table undid Grow")
	}
}

func TestV6MapAutomaticCompactionKeepsWritableCapacity(t *testing.T) {
	// Distinct old buckets keep the later writes from reusing any tombstone.
	m := NewFlatMap[int, int](
		WithKeyHasher(func(k int, _ uintptr) uintptr { return uintptr(k) << 7 }))
	m.Grow(8192)
	old := m.table.Load()
	const tombs, live = 1024, 512
	for k := range tombs {
		m.Store(k, k)
		m.Delete(k)
	}
	// Recreate the gap between a writer observing occupied and winning the
	// resize. Concurrent insert pressure sets aggressive=true, so compaction
	// preserves writable capacity instead of pausing writers to shrink.
	m.shrinkOn = true // Enable only after building the tombstone fixture.
	occupied := int(old.size.Value(v6CntOccupied))
	for k := tombs; k < tombs+live; k++ {
		m.Store(k, k)
	}
	next := m.tryResize(old, occupied)
	if next.bucketLen() < old.bucketLen() || next.size.Value(v6CntTombstones) != 0 || m.Size() != live {
		t.Fatalf("burst compaction: %d -> %d buckets, %d tombstones, Size=%d", old.bucketLen(), next.bucketLen(), next.size.Value(v6CntTombstones), m.Size())
	}
	for k := tombs; k < tombs+live; k++ {
		if v, ok := m.Load(k); !ok || v != k {
			t.Fatalf("after burst compaction, Load(%d)=(%d, %v)", k, v, ok)
		}
	}
}

func TestV6MapAutomaticCompactionCapacity(t *testing.T) {
	testProbeCompaction(t, NewV6Map[int, int], v6SlotsPerBucket, h2Bits, func(m *V6Map[int, int]) probeTestTable {
		old := m.table.Load()
		occupied := int(old.size.Value(v6CntOccupied))
		return probeTestTable{
			shrinkOn:   &m.shrinkOn,
			length:     old.mask + 1,
			growCap:    old.growCap,
			tombstones: old.size.Value(v6CntTombstones),
			compact:    func() { m.tryResize(old, occupied) },
		}
	})
}

// The four probe maps use the same compaction policy. Capture the old
// table and its sampled occupancy before starting a competing writer.
type probeTestTable struct {
	shrinkOn           *bool
	length, tombstones uintptr
	growCap            int
	compact            func()
}

type probeTestMap interface {
	Store(int, int)
	Delete(int)
	LoadAndDelete(int) (int, bool)
	CompareAndDelete(int, int) bool
	Load(int) (int, bool)
	Size() int
	Clear()
}

func testProbeCompaction[M probeTestMap](
	t *testing.T, newMap func(...func(*MapConfig)) M,
	lanes, tagBits int, snapshot func(M) probeTestTable,
) {
	t.Helper()
	// Fill one bucket at a time so new keys cannot reuse earlier tombstones.
	hash := WithKeyHasher(func(k int, _ uintptr) uintptr { return uintptr(k/lanes) << tagBits })
	t.Run("default", func(t *testing.T) {
		m := newMap(WithCapacity(256), hash)
		checkProbeCompaction(t, m, lanes, false, func() probeTestTable { return snapshot(m) })
	})
	t.Run("WithAutoShrink", func(t *testing.T) {
		m := newMap(WithCapacity(256), hash, WithAutoShrink())
		checkProbeCompaction(t, m, lanes, true, func() probeTestTable { return snapshot(m) })
	})
	t.Run("deletesOnly", func(t *testing.T) {
		// Stay on one stripe so the sampling points are deterministic.
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
		for _, auto := range []bool{false, true} {
			opts := []func(*MapConfig){WithCapacity(1024)}
			if auto {
				opts = append(opts, WithAutoShrink())
			}
			m := newMap(opts...)
			floor := snapshot(m).length
			const n = 16384
			for k := range n {
				m.Store(k, k)
			}
			peak := snapshot(m).length
			for k := 1; k < n; k++ {
				switch k % 3 {
				case 0:
					m.Delete(k)
				case 1:
					if v, ok := m.LoadAndDelete(k); !ok || v != k {
						t.Fatalf("LoadAndDelete(%d) = (%d, %t)", k, v, ok)
					}
				case 2:
					if !m.CompareAndDelete(k, k) {
						t.Fatalf("CompareAndDelete(%d) failed", k)
					}
				}
			}
			got := snapshot(m).length
			if peak <= floor || got < floor || (got < peak) != auto {
				t.Fatalf("auto=%t: length %d -> %d, minimum %d", auto, peak, got, floor)
			}
			if v, ok := m.Load(0); !ok || v != 0 || m.Size() != 1 {
				t.Fatalf("auto=%t: Load(0)=(%d, %t) size=%d", auto, v, ok, m.Size())
			}
		}
	})
}

func checkProbeCompaction(
	t *testing.T, m probeTestMap, lanes int, shrink bool, table func() probeTestTable,
) {
	t.Helper()
	minLen := table().length
	fill := func(keep int) probeTestTable {
		m.Clear()
		const peak = 4096
		for k := range peak {
			m.Store(k, k+1)
		}
		// Leave one fresh bucket before the next occupancy sample.
		n := table().growCap - lanes
		for k := peak; k < n; k++ {
			m.Store(k, k+1)
		}
		// Build the tombstone fixture without shrinking on delete. Restore
		// the option before testing the insertion or the competing writer.
		enabled := table().shrinkOn
		*enabled = false
		for k := keep; k < n; k++ {
			m.Delete(k)
		}
		*enabled = shrink
		return table()
	}
	check := func(t *testing.T, old probeTestTable, want uintptr) {
		t.Helper()
		if old.length <= want {
			t.Fatalf("expected a larger table before compaction, got %d", old.length)
		}
		if !shrink {
			want = old.length
		}
		if got := table(); got.length != want || got.tombstones != 0 {
			t.Fatalf("compaction: %d -> %d, want %d, tombstones=%d",
				old.length, got.length, want, got.tombstones)
		}
	}
	t.Run("empty", func(t *testing.T) {
		old := fill(0)
		old.compact()
		check(t, old, minLen)
		if m.Size() != 0 {
			t.Fatal("compacted empty table contains entries")
		}
		m.Store(0, 1)
		if v, ok := m.Load(0); !ok || v != 1 {
			t.Fatal("new table is not writable")
		}
	})
	t.Run("store", func(t *testing.T) {
		// Keep the size samples on one P.
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
		const keep = 64
		old := fill(keep)
		for k := old.growCap - lanes; k < old.growCap; k++ {
			m.Store(k, k+1)
		}
		// The last Store must clear tombstones with either setting.
		check(t, old, 2*minLen)
		if got := m.Size(); got != keep+lanes {
			t.Fatalf("Size=%d, want %d", got, keep+lanes)
		}
		for k := range keep {
			if v, ok := m.Load(k); !ok || v != k+1 {
				t.Fatalf("lost key %d", k)
			}
		}
		for k := old.growCap - lanes; k < old.growCap; k++ {
			if v, ok := m.Load(k); !ok || v != k+1 {
				t.Fatalf("lost triggering insert %d", k)
			}
		}
	})
	t.Run("concurrent", func(t *testing.T) {
		old := fill(0)
		n := old.growCap - lanes
		const extra = 256
		done := make(chan struct{})
		go func() {
			for k := n; k < n+extra; k++ {
				m.Store(k, k+1)
			}
			close(done)
		}()
		old.compact()
		<-done
		// Late inserts may have triggered another resize by now.
		if got := m.Size(); got != extra {
			t.Fatalf("Size=%d, want %d", got, extra)
		}
		for k := n; k < n+extra; k++ {
			if v, ok := m.Load(k); !ok || v != k+1 {
				t.Fatalf("lost concurrent insert %d", k)
			}
		}
	})
}

func TestV6MapCompareWithInterfaceValues(t *testing.T) {
	testCompareInterfaceValues[any](t, NewV6Map[int, any](), 1, 2, []int{1}, []int{2})
	type record struct{ Fields [1]any }
	testCompareInterfaceValues(
		t,
		NewV6Map[int, record](),
		record{[1]any{1}},
		record{[1]any{2}},
		record{[1]any{[]int{1}}},
		record{[1]any{[]int{2}}},
	)
	testCompareCustomEqualOnce(t, func(opts ...func(*MapConfig)) interfaceComparableMap[any] {
		return NewV6Map[int, any](opts...)
	})
}

func TestV6MapComputeRangeRemainingDefersShrink(t *testing.T) {
	// Keep tombstone sampling on one stripe.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	m := NewV6Map[int, int](WithAutoShrink(), WithCapacity(512))
	old := m.table.Load()
	testRemainingShrink(t, m, func() uintptr { return m.table.Load().bucketLen() },
		func(yield func(*MapEntry[int, int]) bool) {
			m.computeRangeRemaining(old, 0, yield, false, false)
		})
}

func TestV6MapComputeRangeRepeatedRebuildStackBounded(t *testing.T) {
	const n = 128
	m := NewV6Map[int, int](
		WithCapacity(n*v6SlotsPerBucket),
		WithKeyHasher(func(k int, _ uintptr) uintptr { return uintptr(k) << h2Bits }),
	)
	for i := range n {
		m.Store(i, i)
	}

	// One key per bucket. Release each Rebuild only once the scan is waiting.
	states := make(chan *v6RebuildState)
	var calls, firstDepth, maxDepth int
	go func() {
		defer close(states)
		var pcs [512]uintptr
		m.ComputeRange(func(e *MapEntry[int, int]) bool {
			if e.Key() != calls {
				t.Errorf("after %d rebuilds: visited key %d, want %d", calls, e.Key(), calls)
				return false
			}
			depth := runtime.Callers(0, pcs[:])
			if calls == 0 {
				firstDepth = depth
			}
			maxDepth = max(maxDepth, depth)
			calls++
			if calls < n {
				states <- m.beginRebuild()
			}
			return true
		})
	}()
	for rs := range states {
		if rs == nil {
			t.Fatal("failed to start Rebuild")
		}
		waitForCondition(t, func() bool { return rs.latch.state.Load() >= latchOneWaiter })
		m.endRebuild(rs)
	}
	if calls != n || maxDepth > firstDepth+2 {
		t.Fatalf("calls=%d, stack depth first=%d max=%d", calls, firstDepth, maxDepth)
	}
}

func TestV6MapSkipIfNotFoundDoesNotResizeOnFullProbe(t *testing.T) {
	// Place all keys at bucket 0 so the first probeLimit buckets become full
	// without triggering a resize (total entries stay well below growCap).
	m := NewV6Map[int, int](
		WithCapacity(4096),
		WithKeyHasher(func(k int, _ uintptr) uintptr {
			return uintptr(k%127) & 0x7f // all hash to start bucket 0
		}),
	)
	table := m.table.Load()
	probeLimit := table.probeLimit
	fillCount := int(probeLimit) * v6SlotsPerBucket
	for k := range fillCount {
		m.Store(k, k)
	}
	if m.table.Load() != table {
		t.Fatalf("setup unexpectedly resized table before test")
	}

	// Missing key hashes to bucket 0 and exhausts probeLimit full buckets.
	missingKey := fillCount + 100
	if m.CompareAndSwap(missingKey, 0, 1) {
		t.Fatal("CompareAndSwap unexpectedly matched missing key")
	}
	if m.table.Load() != table || table.probeLimit != probeLimit {
		t.Fatal("CompareAndSwap on missing key triggered table resize")
	}
	if m.CompareAndDelete(missingKey, 0) {
		t.Fatal("CompareAndDelete unexpectedly matched missing key")
	}
	if m.table.Load() != table || table.probeLimit != probeLimit {
		t.Fatal("CompareAndDelete on missing key triggered table resize")
	}

	// Simulate computeRangeRemaining looking up an already-deleted key from an
	// old frozen table when the live table's probe window is full.
	old := newV6Table[int, int](v6MinBuckets)
	old.entry(0, 0).WriteUnfenced(v6Entry[int, int]{key: missingKey, val: 1})
	old.buckets.At(0).state.Store(v6SetTag(v6FrozenMask, 0, uint8(0x80|missingKey%127)))
	old.nextTable.Store(table)

	m.computeRangeRemaining(old, 0, func(*MapEntry[int, int]) bool {
		t.Fatal("unexpected callback for missing key")
		return false
	}, false, false)
	if m.table.Load() != table || table.probeLimit != probeLimit {
		t.Fatal("computeRangeRemaining on missing key triggered table resize")
	}
}
