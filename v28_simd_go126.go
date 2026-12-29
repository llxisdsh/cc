//go:build !race && go1.26 && !go1.28 && amd64 && goexperiment.simd

package cc

import (
	"math/bits"
	"simd/archsimd"
	"unsafe"
)

// Go 1.26 and 1.27 share the same fixed-width AVX2 backend.
type (
	v28TagWords = archsimd.Uint8x32
	v28Mask     = uint32
	v28Bits     = uint32
)

const (
	v28VectorBytes       = uintptr(32)
	v28SlotsPerBucket    = v28VectorBytes - v28CtrlBytes
	v28MaxSlotsPerBucket = v28SlotsPerBucket
	v28LaneMask          = uint32(1)<<v28SlotsPerBucket - 1
)

// In both releases Uint8x32 occupies exactly one packed bucket.
var _ [v28VectorBytes]byte = [unsafe.Sizeof(v28TagWords{})]byte{}

func v28CheckSIMD() {
	if !archsimd.X86.AVX2() {
		panic("cc: V28Map requires AVX2")
	}
}

// The array loader was renamed in Go 1.27. Both versions can load
// the aligned 32-byte bucket directly as a vector.
func v28LoadTagWords(b v28BucketRef) v28TagWords {
	return *(*v28TagWords)(b.ptr)
}

func v28FirstLane(mask uint32) uintptr { return uintptr(bits.TrailingZeros32(mask)) }
func v28CountBits(mask uint32) int     { return bits.OnesCount32(mask) }

func v28AnyMatch(mask uint32) bool      { return mask != 0 }
func v28FirstMatch(mask uint32) uintptr { return v28FirstLane(mask) }

func v28NextMatch(mask uint32, _ uintptr) uint32 { return mask & (mask - 1) }

// Go 1.26 and 1.27 don't emit VZEROUPPER automatically. Clear the
// upper lanes after extracting the mask, before legacy SSE code runs.
func v28ToBits(mask archsimd.Mask8x32) uint32 {
	bitmap := mask.ToBits()
	archsimd.ClearAVXUpperBits()
	return bitmap
}

func v28Match(words v28TagWords, tag uint8) uint32 {
	return v28ToBits(words.Equal(archsimd.BroadcastUint8x32(tag))) & v28LaneMask
}

func v28MaskBits(mask uint32) uint32 { return mask }

func v28FullBits(words v28TagWords) uint32 {
	// Unsigned min(tag, 1) leaves only empty and deleted tags unchanged.
	return ^v28ToBits(words.Min(archsimd.BroadcastUint8x32(v28TagDeleted)).Equal(words)) & v28LaneMask
}
