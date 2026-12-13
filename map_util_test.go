package cc

import (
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
