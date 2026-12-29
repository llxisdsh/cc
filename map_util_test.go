package cc

import (
	"sync/atomic"
	"testing"
	"unsafe"
)

func calcEntriesSim(ps, cl uintptr) uintptr {
	target := min(cl, 32+32*(ps>>3))
	overhead := 8 + ps
	if target <= overhead {
		return 0
	}
	e := max(min((target-overhead)/ps, 7), 0)
	return e
}

func TestEntriesPerBucket_Simulated(t *testing.T) {
	cases := []struct {
		ps   uintptr
		cl   uintptr
		want uintptr
	}{
		{8, 32, 2},
		{8, 64, 6},
		{8, 128, 6},
		{8, 256, 6},
		{4, 32, 5},
		{4, 64, 5},
		{4, 128, 5},
		{4, 256, 5},
	}
	for _, c := range cases {
		got := calcEntriesSim(c.ps, c.cl)
		if got != c.want {
			t.Fatalf("ps=%d cl=%d got=%d want=%d", c.ps, c.cl, got, c.want)
		}
		target := min(c.cl, 32+32*(c.ps>>3))
		overhead := 8 + c.ps
		bucket := overhead + got*c.ps
		if bucket > target || target-bucket >= c.ps {
			t.Fatalf("ps=%d cl=%d bucket=%d target=%d", c.ps, c.cl, bucket, target)
		}
		if got > 7 {
			t.Fatalf("ps=%d cl=%d got=%d", c.ps, c.cl, got)
		}
	}
}

func TestEntriesPerBucket_Actual(t *testing.T) {
	ps := unsafe.Sizeof(unsafe.Pointer(nil))
	cl := cacheLineSize
	exp := calcEntriesSim(ps, cl)
	if entriesPerBucket != exp {
		t.Fatalf("entriesPerBucket=%d exp=%d", entriesPerBucket, exp)
	}
	size := unsafe.Sizeof(bucket{})
	overhead := 8 + ps
	want := overhead + entriesPerBucket*ps
	if size != want {
		t.Fatalf("bucket size=%d want=%d", size, want)
	}
}

func TestMapResizeChunks(t *testing.T) {
	for _, tc := range []struct {
		oldLen, newLen, cpus uintptr
		wantChunks           uint32
	}{
		{2048, 32, 64, 32}, // At most one task per destination.
		{128, 64, 8, 32},   // Keep the old table's parallelism.
		{32, 2048, 64, 8},  // Grow partitions the sources.
		{128, 32, 1, 8},
		{512, 128, 3, 32}, // Round up to a power of two.
	} {
		chunks, size := mapResizeChunks(tc.oldLen, tc.newLen, tc.cpus)
		base := min(tc.oldLen, tc.newLen)
		if chunks != tc.wantChunks || uintptr(chunks)*size != base {
			t.Errorf("mapResizeChunks(%d, %d, %d) = (%d, %d), want %d chunks covering %d buckets",
				tc.oldLen, tc.newLen, tc.cpus, chunks, size, tc.wantChunks, base)
		}
	}
}

func TestProbeResizeChunks(t *testing.T) {
	for _, tc := range []struct {
		length, cpus, minChunk uintptr
		wantChunks             uint32
	}{
		{8, 64, 8, 1},
		{256, 64, minSlotsPerChunk, 8},
		{4096, 3, 32, 16}, // Round down to a power of two.
		{65536, 64, 32, 512},
	} {
		chunks, size := probeResizeChunks(tc.length, tc.cpus, tc.minChunk)
		if chunks != tc.wantChunks || uintptr(chunks)*size != tc.length {
			t.Errorf("probeResizeChunks(%d, %d, %d) = (%d, %d), want %d chunks",
				tc.length, tc.cpus, tc.minChunk, chunks, size, tc.wantChunks)
		}
	}
}

func TestProbeSize(t *testing.T) {
	size := NewPooledLocalCounterN(2)
	size.Add(probeOccupied, 8)
	size.Add(probeTombstones, 5)
	if got := probeSize(&size); got != 3 {
		t.Fatalf("size = %d, want 3", got)
	}
	size.Add(probeTombstones, 4)
	if got := probeSize(&size); got != 0 {
		t.Fatalf("negative sample returned %d, want 0", got)
	}
}

func TestProbeShrinkLen(t *testing.T) {
	const oldLen, floor = 1024, 128
	const threshold = oldLen / shrinkFraction
	for _, tc := range []struct {
		estimate, frozen int // -1 for frozen means no resize should be claimed.
		want             uintptr
	}{
		{threshold, -1, 0},
		{-1, -1, 0}, // An inconsistent sample must not trigger a freeze.
		{threshold - 1, 0, floor},
		{threshold - 1, 1, floor},
		{threshold - 1, threshold - 1, 256},
		{1, threshold, oldLen},  // In-flight writers restored the load.
		{1, oldLen, 2 * oldLen}, // In-flight writers filled every slot.
	} {
		var allocating atomic.Uint32
		size := NewPooledLocalCounterN(2)
		size.Add(probeOccupied, oldLen)
		size.Add(probeTombstones, uintptr(oldLen-tc.estimate))
		// Reserve at least one empty slot for the next insertion.
		calc := func(n int) uintptr { return nextPowOf2(uintptr(n + 1)) }
		freeze := func() int {
			if tc.frozen < 0 || allocating.Load() != probeAllocating {
				t.Fatalf("unexpected freeze for %+v", tc)
			}
			return tc.frozen
		}
		got, empty := probeShrinkLen(oldLen, floor, 1, &size, &allocating, calc, freeze)
		if got != tc.want || empty != (tc.frozen == 0) || (allocating.Load() != 0) != (got != 0) {
			t.Errorf("%+v: length=%d, empty=%v, allocating=%d", tc, got, empty, allocating.Load())
		}
	}
}

func TestProbeResizeLen(t *testing.T) {
	// One entry per slot makes the rounding and headroom easy to check.
	calcLen := func(n int) uintptr { return nextPowOf2(uintptr(max(n, 1))) }
	for _, tc := range []struct {
		estimate, frozen     int // -1 means the freeze pass must not run.
		aggressive, shrinkOn bool
		want                 uintptr
	}{
		{0, -1, false, false, 256},  // Default compaction skips the freeze pass.
		{0, 0, false, true, 16},     // Empty after freezing.
		{64, 64, false, true, 128},  // Exactly a quarter, with one class spare.
		{65, -1, false, true, 256},  // Compact without shrinking.
		{0, 200, false, true, 256},  // In-flight inserts filled the old table.
		{0, -1, true, true, 256},    // A probe failure never shrinks.
		{256, -1, true, false, 512}, // Extra space under write pressure.
	} {
		var allocating atomic.Uint32
		allocating.Store(probeAllocating)
		freeze := func() int {
			if tc.frozen < 0 {
				t.Fatalf("unexpected freeze for %+v", tc)
			}
			return tc.frozen
		}
		got, empty := probeResizeLen(256, 16, tc.estimate, tc.aggressive, tc.shrinkOn,
			calcLen, freeze, &allocating)
		if got != tc.want || empty != (tc.frozen == 0) {
			t.Errorf("%+v: length=%d, empty=%v", tc, got, empty)
		}
	}
}

func TestBucketShrinkLen(t *testing.T) {
	for _, width := range []uintptr{8, 32} { // V6 and V28 metadata
		lines := nextPowOf2(maxProcs())
		budget := lines * (cacheLineSize / width)
		for _, tc := range []struct{ old, target, want uintptr }{
			{32 * budget, 1, budget},              // Limit by P count.
			{8 * budget, 1, max(1, budget/2)},     // Limit by old capacity.
			{32 * budget, 2 * budget, 2 * budget}, // Keep room for live entries.
		} {
			if got := bucketShrinkLen(tc.old, tc.target, width); got != tc.want {
				t.Errorf("width=%d, %d -> %d: got %d, want %d",
					width, tc.old, tc.target, got, tc.want)
			}
		}
	}
}

func TestProbeResizeWaitingWriter(t *testing.T) {
	for _, live := range []int{0, 1} {
		var allocating atomic.Uint32
		var table, next atomic.Pointer[int]
		old, replacement := new(int), new(int)
		table.Store(old)
		allocating.Store(probeAllocating)
		done := make(chan *int, 1)
		freeze := func() int {
			// The waiter arrives after the last occupancy sample.
			go func() {
				current, target := waitForProbeResize(&table, &next, old, &allocating)
				if target != nil {
					done <- target
				} else {
					done <- current
				}
			}()
			waitForCondition(t, func() bool { return allocating.Load() == probeContended })
			return live
		}
		length, empty := probeResizeLen(256, 32, live, false, true,
			calcTableLen, freeze, &allocating)
		if live == 0 {
			// A direct publication must wake the waiter without a copy target.
			publishProbeTable(&table, old, replacement)
			if length != 32 || !empty {
				t.Fatalf("empty resize: length=%d, empty=%v", length, empty)
			}
		} else {
			next.Store(replacement)
			if length != 256 || empty {
				t.Fatalf("contended resize: length=%d, empty=%v", length, empty)
			}
		}
		if <-done != replacement {
			t.Fatal("waiter did not pick up the replacement")
		}
	}
}
