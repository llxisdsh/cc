package cc

import (
	"math/bits"
	"reflect"
	"runtime"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/llxisdsh/cc/internal/opt"
)

// ============================================================================
// Private Constants
// ============================================================================

const (
	bitSize       = 32 << (^uint(0) >> 63) // 32 or 64
	maxInt        = 1<<(bitSize-1) - 1     // maxInt32 or maxInt64
	cacheLineSize = opt.CacheLineSize_     // size of a cache line in bytes
)

const (
	// opByteIdx reserves the highest byte of meta for extended status flags
	opByteIdx    = 7
	opLockMask   = uint64(1) << (opByteIdx*8 + 7)
	opNextMask   = uint64(1) << (opByteIdx*8 + 6)
	metaDataMask = uint64(0x00ffffffffffffff)

	// entriesPerBucket defines the number of per-bucket entry pointers.
	// Computed at compile time to avoid padding while packing buckets
	// tightly within cache lines.
	//
	// Calculation:
	//   ptrSize  = sizeof(unsafe.Pointer)
	//   overhead = 8(meta) + ptrSize(next)
	//   target   = min(CacheLineSize, base)
	//   base     = 32 on 32-bit, 64 on 64-bit
	//   entries  = min(7, (target - overhead) / ptrSize)
	//
	// Rationale:
	//   - 64-bit: bucket size becomes 64B → 1/2/4 buckets per
	//     64/128/256B cache line, with no per-bucket padding.
	//   - 32-bit: bucket size becomes 32B → 2/4/8 buckets per
	//     64/128/256B cache line, also without padding.
	//
	// Example outcomes (cacheLineSize → entriesPerBucket):
	//   64bit: 32B → 2; 64B → 6; 128B → 6; 256B → 6
	//   32bit: 32B → 5; 64B → 5; 128B → 5; 256B → 5
	pointerSize    = unsafe.Sizeof(unsafe.Pointer(nil))
	bucketOverhead = unsafe.Sizeof(struct {
		meta uint64
		next unsafe.Pointer
	}{})
	maxBucketBytes   = min(cacheLineSize, 32+32*(pointerSize/8))
	entriesPerBucket = min(7, (maxBucketBytes-bucketOverhead)/pointerSize)

	// Metadata constants for bucket entry management
	metaEmpty uint64 = 0
	metaMask  uint64 = 0x8080808080808080 >>
		(64 - min(entriesPerBucket*8, 64))

	// h2 byte format: [1-bit: non-empty flag][7-bit: entropy]
	h2Empty  = 0
	h2Bits   = 7
	h2TopBit = 1 << h2Bits // 0x80, non-empty marker
)

const (
	// shrinkFraction: shrink table when occupancy < 1/shrinkFraction
	shrinkFraction = 8
	// loadFactor: resize table when occupancy > loadFactor
	loadFactor = 0.75
	// minTableLen: minimum number of buckets
	minTableLen = 32
	// minBucketsPerCPU: threshold for parallel resizing
	minBucketsPerCPU = 4
	// resizeOverPartition: over-partition factor to reduce resize tail latency
	resizeOverPartition = 8
)

// Grow passes a positive sizeAdd and Shrink passes zero. Negative values
// request a load check after taking ownership of the resize.
const (
	automaticResize    = -1 // Double or halve the table.
	automaticShrinkFit = -2 // Shrink several levels after bulk deletion.
)

type mapRebuildHint uint8

const (
	mapNoHint mapRebuildHint = iota
	mapGrowHint
	mapShrinkHint
	mapRebuildBlockWritersHint
	mapRebuildAllowWritersHint
)

type computeOp uint8

const (
	cancelOp computeOp = iota
	updateOp
	deleteOp
)

type computeFlags uint8

const (
	computeInit           computeFlags = 1 << iota // auto-init table if nil
	computeIgnoreHint                              // skip rebuild cooperation
	computeSkipIfFound                             // fast path: skip lock if key found
	computeSkipIfNotFound                          // fast path: skip lock if key not found
	computeUsesValue                               // val is *V, not func(e *MapEntry[K, V])
	computeSkipShrink                              // defer auto-shrink to caller (ComputeRange)
)

var maxProcs_ = uintptr(max(runtime.GOMAXPROCS(0), 1))

//go:nosplit
func maxProcs() uintptr {
	return maxProcs_
}

// ============================================================================
// Private struct definitions
// ============================================================================

// counterStripe represents a striped counter to reduce contention.
//
// Padding strategy:
//   - amd64: Padding is omitted by default as a size/performance trade-off;
//     project benchmarks have not shown enough benefit to justify larger
//     counter stripes on common amd64 CPUs.
//   - Other architectures: Padding is automatically enabled by default
//     to prevent false sharing, unless listed below.
//   - 32‑bit arches: Padding is automatically disabled to save memory.
//   - wasm: Padding is automatically disabled because there is no physical cache.
//
// Manual override via build options:
//   - cc_enable_padding – force padding on any architecture.
//   - cc_disable_padding – force disable padding on any architecture.
//
// When padding is active, each stripe occupies a full cache line.
// This consumes a small amount of extra memory, but significantly reduces
// performance loss due to false sharing.
type counterStripe struct {
	_ [(opt.CacheLineSize_ - unsafe.Sizeof(struct {
		c uintptr
	}{})%opt.CacheLineSize_) % opt.CacheLineSize_ * opt.Padding_]byte
	c uintptr // Counter value, accessed atomically
}

// ============================================================================
// Utility Functions
// ============================================================================

// cacheHash determines whether the hash value of key type K should be cached
// inside pointer-based map entries.
//
// Heuristics:
//   - Small Keys (< 2 words, e.g., integers, floats, pointers): Caching is disabled.
//     Recalculating hash or comparing keys directly is extremely cheap, so the
//     cached hash mostly adds memory traffic.
//   - Large Keys (>= 2 words, e.g., strings, interfaces, structs): Caching is enabled.
//     The main measured win is concurrent string-key insertion, especially paths
//     that trigger resize/copy, because migration can reuse the stored hash
//     instead of re-hashing every key. Hit loads still verify the full key after
//     the metadata match, so cached hash has little effect there. Misses and hash
//     collisions can benefit from the extra hash check before key equality, but
//     that is secondary to the insert/resize gain.
//
// Compilation & Performance:
// This function is a zero-cost abstraction. Since `unsafe.Sizeof(*new(K))` is a
// compile-time constant, the Go compiler completely inlines this check and performs
// Dead Code Elimination (DCE) at compile-time. As a result, there are no runtime
// branches or function call overheads.
//
//go:nosplit
func cacheHash[K comparable]() bool {
	// return unsafe.Sizeof(*new(K)) >= 2*unsafe.Sizeof(uintptr(0))
	// Disabled after trade-off evaluation.
	return false
}

// calcParallelism calculates the number of goroutines for parallel processing.
// return value must be a power of 2
//
//go:nosplit
func calcParallelism(items, cpus uintptr) uintptr {
	return nextPowOf2(min(items/minBucketsPerCPU, cpus))
}

// mapResizeChunks partitions source buckets on grow and destination buckets
// on shrink. Each destination has one writer, even when many sources fold
// into it. Cap the task count to avoid empty work on large shrinks.
// Both counts are powers of two, so the chunks cover base exactly.
func mapResizeChunks(oldLen, newLen, cpus uintptr) (uint32, uintptr) {
	base := min(oldLen, newLen)
	chunks := uint32(min(calcParallelism(oldLen, cpus*resizeOverPartition), base))
	return chunks, base >> bits.TrailingZeros32(chunks)
}

const (
	// An exhausted probe window needs a resize even without a size sample.
	probeLimitReached = -1
	minSlotsPerChunk  = 32 // DWHT and OFHT use individual slots.

	// Sample point deletes before summing striped counters.
	shrinkCheckMask = 31

	// All probe tables use the same two striped counters.
	probeOccupied   = 0
	probeTombstones = 1

	// The resize owner changes allocating from 0 to 1. A waiting writer
	// can mark it 2 without taking ownership. The field never resets.
	// Helpers watch nextTable or the current table pointer for progress.
	probeAllocating = 1
	probeContended  = 2
)

// Probe tables partition the source, even on shrink. Bound the cost of
// claiming and completing chunks when a small table has many helpers.
func probeResizeChunks(length, cpus, minChunk uintptr) (uint32, uintptr) {
	want := min(length/minChunk, cpus*resizeOverPartition)
	shift := bits.Len(uint(max(want, 1))) - 1
	return 1 << shift, length >> shift
}

// Writers can update different stripes, so clamp only the final difference.
func probeSize(size *PooledLocalCounterN) int {
	occupied, tombstones := size.ValuePair(probeOccupied, probeTombstones)
	return max(int(occupied-tombstones), 0)
}

// Reusing a tombstone can make a hot key hit the same sample repeatedly.
// Avoid a global sum while the local stripe still looks dense. Updates
// can run on different Ps, so only use this as a hint.
func probeShrinkSample(local uintptr, size *PooledLocalCounterN) bool {
	return local&shrinkCheckMask == 0 && int(local) > int(size.Get(probeOccupied)/2)
}

// probeShrinkLen claims a sparse table after a deletion. Zero means the
// caller has no work. Once claimed, frozen slots require a replacement even
// if in-flight inserts have brought the load back above the threshold.
func probeShrinkLen(
	oldLen, minLen, lanes uintptr, size *PooledLocalCounterN, allocating *atomic.Uint32,
	calcLen func(int) uintptr, freezeAndCount func() int,
) (length uintptr, empty bool) {
	if oldLen <= minLen || allocating.Load() != 0 {
		return 0, false
	}
	threshold := oldLen * lanes / shrinkFraction
	occupied, tombstones := size.ValuePair(probeOccupied, probeTombstones)
	// An inconsistent negative sample wraps and skips this attempt.
	if occupied-tombstones >= threshold || !allocating.CompareAndSwap(0, probeAllocating) {
		return 0, false
	}
	live := freezeAndCount()
	if uintptr(live) >= threshold {
		// In-flight inserts may even have crossed the growth threshold.
		return max(oldLen, calcLen(live)), false
	}
	// Leave room for another live set, just as after a bulk deletion in Map.
	return max(calcLen(live*2), minLen), live == 0
}

// probeResizeLen sizes the next table by live entries. Tombstones count
// toward the resize trigger but need no space in the new table.
// Until every slot is frozen, in-flight inserts can fill the old table.
// Keep at least its capacity whenever we skip the separate freeze pass.
func probeResizeLen(
	oldLen, minLen uintptr, live int, aggressive, shrinkOn bool,
	calcLen func(int) uintptr, freezeAndCount func() int, allocating *atomic.Uint32,
) (length uintptr, empty bool) {
	fit := max(calcLen(live), minLen)
	if aggressive {
		// Probe exhaustion or concurrent inserts justify one extra size
		// class, capped at four times the old capacity.
		return max(oldLen, min(fit<<1, oldLen<<2)), false
	}
	if !shrinkOn || fit > oldLen>>2 {
		return max(oldLen, fit), false
	}

	// Only freeze separately if the estimate fits in a quarter of old.
	// Leave one class spare so a short burst need not grow the table back.
	live = freezeAndCount()
	if live == 0 {
		return minLen, true
	}
	fit = max(calcLen(live), minLen)
	if fit < oldLen {
		// Inserts stalled by frozen slots no longer advance the counters.
		// Keep capacity for those writers and only clear the tombstones.
		if allocating.Load() == probeContended {
			return oldLen, false
		}
		fit <<= 1
	}
	return fit, false
}

// V6 and V28 can keep reusing tombstones without another resize. After a
// large shrink, too few lines of bucket metadata leave readers contending
// with writers indefinitely. Aim for one line per P, but let this reserve
// retain at most 1/16 of the old table. Explicit Shrink skips the reserve.
func bucketShrinkLen(oldLen, target, bucketSize uintptr) uintptr {
	bucketsPerLine := cacheLineSize / bucketSize
	reserve := min(oldLen/16, nextPowOf2(maxProcs())*bucketsPerLine)
	return max(target, reserve)
}

// A resize with no live entries can replace old without publishing a copy
// target. Clear can also replace old while helpers wait for the allocator.
func waitForProbeResize[T any](
	table, next *atomic.Pointer[T], old *T, allocating *atomic.Uint32,
) (current, target *T) {
	for spins := 0; ; {
		if current = table.Load(); current != old {
			return current, nil
		}
		if target = next.Load(); target != nil {
			return old, target
		}
		// This is a sizing hint. A late signal cannot change a chosen target.
		if allocating.Load() == probeAllocating {
			allocating.Store(probeContended)
		}
		delay(&spins)
	}
}

// Bucket writers join a resize before probing. Yield their CPUs to the
// remaining copiers. Slot writers join later, often just before publication,
// so a short spin can save a trip through the scheduler.
func waitForTableChange[T any](table *atomic.Pointer[T], old *T, spin bool) *T {
	for spins := 0; ; {
		if current := table.Load(); current != old {
			return current
		}
		if spin {
			delay(&spins)
		} else {
			runtime.Gosched()
		}
	}
}

// Record the longest probe before marking the chunk done. The last copier
// uses the maximum across all chunks to bound searches in the new table.
func recordMaxProbe(longest *atomic.Uintptr, probe uintptr) {
	for prev := longest.Load(); probe > prev; prev = longest.Load() {
		if longest.CompareAndSwap(prev, probe) {
			return
		}
	}
}

// Old clusters may have dispersed. Recompute the limit to avoid needless
// probes on misses while keeping every copied entry reachable.
func copiedProbeLimit(length, maxProbe uintptr) uintptr {
	return min(length, max((maxProbe+1)<<1, calcProbeLimit(length)))
}

// If Clear replaced old, the resize target was discarded. Retrying
// writers must pick up the current table.
func publishProbeTable[T any](table *atomic.Pointer[T], old, next *T) *T {
	if table.CompareAndSwap(old, next) {
		return next
	}
	return table.Load()
}

// calcTableLen computes the bucket count for the table
// return value must be a power of 2
//
//go:nosplit
func calcTableLen(capacity int) uintptr {
	tableLen := uintptr(minTableLen)
	const minThreshold = int(float64(minTableLen*entriesPerBucket) * loadFactor)
	if capacity >= minThreshold {
		const invFactor = 1.0 / (float64(entriesPerBucket) * loadFactor)
		// +entriesPerBucket-1 is used to compensate for calculation
		// inaccuracies
		tableLen = nextPowOf2(
			uintptr(float64(uintptr(capacity)+entriesPerBucket-1) * invFactor),
		)
	}
	return tableLen
}

// calcSizeLen computes the size count for the table
// return value must be a power of 2
//
//go:nosplit
func calcSizeLen(tableLen, cpus uintptr) uintptr {
	return nextPowOf2(min(cpus, tableLen>>10))
}

// nextPowOf2 calculates the smallest power of 2 that is greater than or equal
// to n.
// Compatible with both 32-bit and 64-bit systems.
//
//go:nosplit
func nextPowOf2(v uintptr) uintptr {
	if v <= 0 {
		return 1
	}
	v--
	v |= v >> 1
	v |= v >> 2
	v |= v >> 4
	v |= v >> 8
	v |= v >> 16
	if bitSize == 64 {
		v |= v >> 32
	}
	v++
	return v
}

// calcProbeLimit returns a dynamically scaling probe limit based on the array
// length. It provides a logarithmic safety margin to naturally accommodate
// hash clustering, avoiding spurious probe-limit resizes on large tables.
//
//go:nosplit
func calcProbeLimit(length uintptr) uintptr {
	if length == 0 {
		return 16
	}
	return 16 + uintptr(bits.TrailingZeros(uint(length)))*2
}

// noescape hides a pointer from escape analysis. noescape is
// the identity function, but escape analysis doesn't think the
// output depends on the input.  noescape is inlined and currently
// compiles down to zero instructions.
// USE CAREFULLY!
//
//go:nosplit
//go:nocheckptr
func noescape(p unsafe.Pointer) unsafe.Pointer {
	x := uintptr(p)
	//nolint:all
	//goland:noinspection ALL
	return unsafe.Pointer(x ^ 0)
}

//go:nosplit
//go:nocheckptr
func noEscape[T any](p *T) *T {
	return (*T)(noescape(unsafe.Pointer(p)))
}

// ============================================================================
// SWAR Utilities
// ============================================================================

// h1 extracts the bucket index from a hash value.
// The hash format is unified: [high bits: bucket index] [low h2Bits: h2 entropy]
// This allows branch-free extraction for all key types.
//
//go:nosplit
func h1(h uintptr) uintptr {
	return h >> h2Bits
}

// h2 extracts the byte-level hash for in-bucket lookups.
// Uses the low h2Bits of the hash value.
//
//go:nosplit
func h2(h uintptr) uint8 {
	return uint8(h) | h2TopBit
}

// broadcast replicates a byte value across all bytes of an uint64.
//
//go:nosplit
func broadcast(b uint8) uint64 {
	return 0x0101010101010101 * uint64(b)
}

// firstMarkedByteIndex finds the index of the first marked byte in an uint64.
// It uses the trailing zeros count to determine the position of the first set
// bit, then converts that bit position to a byte index (dividing by 8).
//
// Parameters:
//   - w: A uint64 value with bits set to mark specific bytes
//
// Returns:
//   - The index (0-7) of the first marked byte in the uint64
//
//go:nosplit
func firstMarkedByteIndex(w uint64) uintptr {
	return uintptr(bits.TrailingZeros64(w)) >> 3
}

// markZeroBytes implements SWAR (SIMD Within A Register) byte search.
// It may produce false positives (e.g., for 0x0100), so results should be
// verified. Returns an uint64 with the most significant bit of each byte set if
// that byte is zero.
//
// Notes:
//   - This SWAR algorithm identifies byte positions containing zero values.
//   - The operation (w - 0x0101010101010101) triggers underflow for zero-value
//     bytes, causing their most significant bit (MSB) to flip to 1.
//   - The subsequent &^ operation isolates the MSB markers specifically for
//     bytes, that were originally zero.
//   - Finally, & metaMask filters to only consider relevant data slots,
//     using the mask-defined marker bits (MSB of each byte).
//
//go:nosplit
func markZeroBytes(w uint64) uint64 {
	return (w - 0x0101010101010101) &^ w & metaMask
}

// setByte replaces byte lane idx in w. Masking the lane bounds the shift
// to 0..56 so the compiler can omit the fixup for shifts of 64 or more.
//
//go:nosplit
func setByte(w uint64, b uint8, idx uintptr) uint64 {
	shift := (idx & 7) << 3
	return (w &^ (0xff << shift)) | (uint64(b) << shift)
}

// ============================================================================
// Slice and Array Utilities
// ============================================================================

// unsafeSlice provides semi-ergonomic limited slice-like functionality
// without bounds checking for fixed sized slices.
type unsafeSlice[T any] struct {
	ptr unsafe.Pointer
}

// makeUnsafeSlice creates a new unsafeSlice with the specified length.
//
//go:nosplit
func makeUnsafeSlice[T any](len uintptr) unsafeSlice[T] {
	return unsafeSlice[T]{ptr: unsafe.Pointer(unsafe.SliceData(make([]T, len)))}
}

// toUnsafeSlice converts a pointer to a fixed-size slice/array into an unsafeSlice.
//
//go:nosplit
func toUnsafeSlice[T any](ptr *T) unsafeSlice[T] {
	return unsafeSlice[T]{ptr: unsafe.Pointer(ptr)}
}

// At returns a pointer to the i-th element of the slice without bounds checking.
//
//go:nosplit
func (s unsafeSlice[T]) At(i uintptr) *T {
	return (*T)(unsafe.Add(s.ptr, i*unsafe.Sizeof(*new(T))))
}

// ============================================================================
// Locker Utilities
// ============================================================================

// noCopy may be added to structs which must not be copied
// after the first use.
//
// See https://golang.org/issues/8005#issuecomment-190753527
// for details.
//
// Note that it must not be embedded, due to the Lock and Unlock methods.
type noCopy struct{}

// Lock is a no-op used by -copylocks checker from `go vet`.
func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}

func delay(spins *int) {
	if runtime_canSpin(*spins) {
		*spins++
		runtime_doSpin()
		return
	}
	*spins = 0
	// prioritizeLowLatency: lower latency over CPU usage.
	// Uses runtime.Gosched() for faster retries, unlike time.Sleep()
	// which increases throughput but results in slightly higher tail latency.
	const prioritizeLowLatency = true
	if prioritizeLowLatency {
		runtime.Gosched()
	} else {
		// time.Sleep with non-zero duration (≈Millisecond level) works
		// effectively as backoff under high concurrency.
		// The 500µs duration is derived from Facebook/folly's implementation:
		// https://github.com/facebook/folly/blob/main/folly/synchronization/detail/Sleeper.h
		time.Sleep(500 * time.Microsecond)
	}
}

// nolint:all
//
//go:linkname runtime_canSpin sync.runtime_canSpin
//goland:noinspection ALL
func runtime_canSpin(i int) bool

// nolint:all
//
//go:linkname runtime_doSpin sync.runtime_doSpin
//goland:noinspection ALL
func runtime_doSpin()

// ============================================================================
// Hash Utilities
// ============================================================================

// intHash computes the hash for integer keys.
// The switch on unsafe.Sizeof is evaluated at compile time for each generic instantiation.
// The Go compiler (since 1.18) will perform Dead Code Elimination (DCE) to remove
// unreachable branches, resulting in a zero-cost abstraction (no runtime branch).
//
//go:nosplit
func intHash[K any](ptr unsafe.Pointer) uintptr {
	switch unsafe.Sizeof(*new(K)) {
	case 8:
		if bitSize == 64 {
			return *(*uintptr)(ptr)
		} else {
			v := *(*uint64)(ptr)
			return uintptr(v>>32) ^ uintptr(v)
		}
	case 4:
		if bitSize == 32 {
			return *(*uintptr)(ptr)
		} else {
			return uintptr(*(*uint32)(ptr))
		}
	case 2:
		return uintptr(*(*uint16)(ptr))
	case 1:
		return uintptr(*(*uint8)(ptr))
	default:
		return 0
	}
}

type (
	// HashFunc is the function to hash a value of type K.
	HashFunc func(ptr unsafe.Pointer, seed uintptr) uintptr
	// EqualFunc is the function to compare two values of type V.
	EqualFunc func(ptr unsafe.Pointer, other unsafe.Pointer) bool
)

// A type containing an interface can have a Go equality function that panics
// for particular dynamic values. Ordinary writes may only use it for dedup
// when every value of the type is safe to compare, or the caller supplies
// an equality function.
func canDedupValue[V any](equal, custom EqualFunc) bool {
	return custom != nil || (equal != nil && !containsInterface(reflect.TypeFor[V]()))
}

// Follow only the parts that Go equality examines. Blank fields, empty
// arrays and the targets of pointers cannot trigger an interface comparison.
func containsInterface(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Interface:
		return true
	case reflect.Array:
		return t.Len() != 0 && containsInterface(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			f := t.Field(i)
			if f.Name != "_" && containsInterface(f.Type) {
				return true
			}
		}
	}
	return false
}

//go:nosplit
func defaultHasher[K comparable, V any]() (
	keyHash HashFunc,
	valEqual EqualFunc,
	intKey bool,
) {
	keyHash, valEqual = defaultHasherUsingBuiltIn[K, V]()

	switch any(*new(K)).(type) {
	case uint, int, uintptr,
		uint64, int64,
		uint32, int32,
		uint16, int16,
		uint8, int8:
		return keyHash, valEqual, true
	default:
		// for types like integers
		kType := reflect.TypeFor[K]()
		switch kType.Kind() {
		case reflect.Uint, reflect.Int, reflect.Uintptr,
			reflect.Int64, reflect.Uint64,
			reflect.Int32, reflect.Uint32,
			reflect.Int16, reflect.Uint16,
			reflect.Int8, reflect.Uint8:
			return keyHash, valEqual, true
		default:
			return keyHash, valEqual, false
		}
	}
}

// defaultHasherUsingBuiltIn gets Go's built-in hash and equality functions
// for the specified types using reflection.
//
// This approach provides direct access to the type-specific functions without
// the overhead of switch statements, resulting in better performance.
//
// Notes:
//   - This implementation relies on Go's internal type representation
//   - It should be verified for compatibility with each Go version upgrade
//
//go:nosplit
func defaultHasherUsingBuiltIn[K comparable, V any]() (
	keyHash HashFunc,
	valEqual EqualFunc,
) {
	mapType := iTypeOf((map[K]V)(nil)).MapType()
	return mapType.Hasher, mapType.Elem.Equal
}

type (
	iTFlag   uint8
	iKind    uint8
	iNameOff int32
)

// TypeOff is the offset to a type from moduledata.types.  See resolveTypeOff in
// runtime.
type iTypeOff int32

type iType struct {
	Size_       uintptr
	PtrBytes    uintptr // number of (prefix) bytes in the type that can contain pointers
	Hash        uint32  // hash of type; avoids computation in hash tables
	TFlag       iTFlag  // extra type information flags
	Align_      uint8   // alignment of variable with this type
	FieldAlign_ uint8   // alignment of struct field with this type
	Kind_       iKind   // enumeration for C
	// function for comparing objects of this type
	// (ptr to object A, ptr to object B) -> ==?
	Equal func(unsafe.Pointer, unsafe.Pointer) bool
	// GCData stores the GC type data for the garbage collector.
	// Normally, GCData points to a bitmask that describes the
	// ptr/nonptr fields of the type. The bitmask will have at
	// least PtrBytes/ptrSize bits.
	// If the TFlagGCMaskOnDemand bit is set, GCData is instead a
	// **byte and the pointer to the bitmask is one dereference away.
	// The runtime will build the bitmask if needed.
	// (See runtime/type.go:getGCMask.)
	// Note: multiple types may have the same value of GCData,
	// including when TFlagGCMaskOnDemand is set. The types will, of course,
	// have the same pointer layout (but not necessarily the same size).
	GCData    *byte
	Str       iNameOff // string form
	PtrToThis iTypeOff // type for pointer to this type, may be zero
}

//go:nosplit
func (t *iType) MapType() *iMapType {
	return (*iMapType)(unsafe.Pointer(t))
}

type iMapType struct {
	iType
	Key   *iType
	Elem  *iType
	Group *iType // internal type representing a slot group
	// function for hashing keys (ptr to key, seed) -> hash
	Hasher func(unsafe.Pointer, uintptr) uintptr
}

//go:nosplit
func iTypeOf(a any) *iType {
	eface := *(*iEmptyInterface)(unsafe.Pointer(&a))
	// Types are either static (for compiler-created types) or
	// heap-allocated but always reachable (for reflection-created
	// types, held in the central map). So there is no need to
	// escape types. noescape here help avoid unnecessary escape
	// of v.
	return (*iType)(noescape(unsafe.Pointer(eface.Type)))
}

type iEmptyInterface struct {
	Type *iType
	Data unsafe.Pointer
}

// ============================================================================
// Atomic Utilities
// ============================================================================

// isTSO_ detects TSO architectures; on TSO, plain reads/writes are safe for
// pointers and native word-sized integers
//
//goland:noinspection GoBoolExpressions
const isTSO_ = runtime.GOARCH == "amd64" ||
	runtime.GOARCH == "386" ||
	runtime.GOARCH == "s390x"

//goland:noinspection GoBoolExpressions
const noRaceTSO_ = !opt.Race_ && isTSO_

// loadPtr loads a pointer atomically on non-TSO architectures.
// On TSO architectures, it performs a plain pointer load.
//
//nolint:unused
//go:nosplit
func loadPtr(addr *unsafe.Pointer) unsafe.Pointer {
	if noRaceTSO_ {
		return *addr
	} else {
		return atomic.LoadPointer(addr)
	}
}

// storePtr stores a pointer atomically on non-TSO architectures.
// On TSO architectures, it performs a plain pointer store.
//
//nolint:unused
//go:nosplit
func storePtr(addr *unsafe.Pointer, val unsafe.Pointer) {
	if noRaceTSO_ {
		*addr = val
	} else {
		atomic.StorePointer(addr, val)
	}
}

//nolint:unused
//go:nosplit
func loadUint64(addr *uint64) uint64 {
	if noRaceTSO_ && bitSize == 64 {
		return *addr
	} else {
		return atomic.LoadUint64(addr)
	}
}

//nolint:unused
//go:nosplit
func storeUint64(addr *uint64, val uint64) {
	if noRaceTSO_ && bitSize == 64 {
		*addr = val
	} else {
		atomic.StoreUint64(addr, val)
	}
}

//nolint:unused
//go:nosplit
func loadUint32(addr *uint32) uint32 {
	if noRaceTSO_ {
		return *addr
	} else {
		return atomic.LoadUint32(addr)
	}
}

//nolint:unused
//go:nosplit
func storeUint32(addr *uint32, val uint32) {
	if noRaceTSO_ {
		*addr = val
	} else {
		atomic.StoreUint32(addr, val)
	}
}

//nolint:unused
//go:nosplit
func loadUintptr(addr *uintptr) uintptr {
	if noRaceTSO_ {
		return *addr
	} else {
		return atomic.LoadUintptr(addr)
	}
}

//nolint:unused
//go:nosplit
func storeUintptr(addr *uintptr, val uintptr) {
	if noRaceTSO_ {
		*addr = val
	} else {
		atomic.StoreUintptr(addr, val)
	}
}

// loadUint64Fast performs a non-atomic read, safe only when the caller holds
// a relevant lock or is within a seqlock read window.
//
//nolint:unused
//go:nosplit
func loadUint64Fast(addr *uint64) uint64 {
	if opt.Race_ {
		return atomic.LoadUint64(addr)
	} else {
		return *addr
	}
}

// storeUint64Fast performs a non-atomic write, safe only for thread-private or
// not-yet-published memory locations.
//
//nolint:unused
//go:nosplit
func storeUint64Fast(addr *uint64, val uint64) {
	if opt.Race_ {
		atomic.StoreUint64(addr, val)
	} else {
		*addr = val
	}
}

//nolint:unused
//go:nosplit
func loadUint32Fast(addr *uint32) uint32 {
	if opt.Race_ {
		return atomic.LoadUint32(addr)
	} else {
		return *addr
	}
}

//nolint:unused
//go:nosplit
func storeUint32Fast(addr *uint32, val uint32) {
	if opt.Race_ {
		atomic.StoreUint32(addr, val)
	} else {
		*addr = val
	}
}

//nolint:unused
//go:nosplit
func loadUintptrFast(addr *uintptr) uintptr {
	if opt.Race_ {
		return atomic.LoadUintptr(addr)
	} else {
		return *addr
	}
}

//nolint:unused
//go:nosplit
func storeUintptrFast(addr *uintptr, val uintptr) {
	if opt.Race_ {
		atomic.StoreUintptr(addr, val)
	} else {
		*addr = val
	}
}

// Concurrency variable access rules
// 1. If a variable has atomic writes outside locks:
//    - Must use atomic loads AND stores inside locks
//    - Example:
//      var value int32
//      func update() {
//          atomic.StoreInt32(&value, 1) // external atomic write
//      }
//      func lockedOp() {
//          mu.Lock()
//          defer mu.Unlock()
//          v := atomic.LoadInt32(&value) // internal atomic load
//          atomic.StoreInt32(&value, v+1) // internal atomic store
//      }
//
// 2. If a variable only has atomic reads outside locks:
//    - Only need atomic stores inside locks (atomic loads not required)
//    - Example:
//      func read() int32 {
//          return atomic.LoadInt32(&value) // external atomic read
//      }
//      func lockedOp() {
//          mu.Lock()
//          defer mu.Unlock()
//          // Normal read sufficient (lock guarantees visibility)
//          v := value
//          // But writes need atomic store:
//          atomic.StoreInt32(&value, 42)
//      }
//
// 3. If a variable has no external access:
//    - No atomic operations needed inside locks
//    - Normal reads/writes sufficient (lock provides full protection)
//    - Example:
//      func lockedOp() {
//          mu.Lock()
//          defer mu.Unlock()
//          value = 42 // normal write
//          v := value // normal read
//      }
