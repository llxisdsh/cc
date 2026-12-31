//go:build !race && go1.28 && goexperiment.simdstable

package cc

import (
	"math/bits"
	"simd"
)

type (
	v28TagWords = simd.Uint8s
	v28Mask     = simd.Mask8s
	v28Bits     = uint64
)

const (
	v28MaxVectorBytes    = 64
	v28MaxSlotsPerBucket = v28MaxVectorBytes - v28CtrlBytes
)

// The SIMD width is fixed for the lifetime of the process.
var (
	v28VectorBytes    = uintptr(simd.VectorBits() / 8)
	v28SlotsPerBucket = v28VectorBytes - v28CtrlBytes
	// One-based lane IDs leave zero for the four control bytes.
	v28LaneIDs = func() (ids [v28MaxVectorBytes]uint8) {
		for i := range min(v28SlotsPerBucket, v28MaxSlotsPerBucket) {
			ids[i] = uint8(i + 1)
		}
		return ids
	}()
)

func v28CheckSIMD() {
	// Alignment requires a power of two and each mask must fit in a uint64.
	if v28VectorBytes < 16 || v28VectorBytes > v28MaxVectorBytes || v28VectorBytes&(v28VectorBytes-1) != 0 {
		panic("cc: unsupported V28 SIMD vector size")
	}
}

func v28FirstLane(mask uint64) uintptr { return uintptr(bits.TrailingZeros64(mask)) }
func v28CountBits(mask uint64) int     { return bits.OnesCount64(mask) }

func v28LoadTagWords(b v28BucketRef) simd.Uint8s {
	// The compiler folds this switch for each vector width. Fixed arrays
	// avoid unsafe.Slice's pointer overflow check on every probe.
	switch (simd.Uint8s{}).Len() {
	case 16:
		return simd.LoadUint8s((*[16]uint8)(b.ptr)[:])
	case 32:
		return simd.LoadUint8s((*[32]uint8)(b.ptr)[:])
	default:
		return simd.LoadUint8s((*[64]uint8)(b.ptr)[:])
	}
}

func v28Match(words simd.Uint8s, tag uint8) simd.Mask8s {
	ctrl := simd.LoadUint8s(v28LaneIDs[:]).Equal(simd.Uint8s{})
	return words.Equal(simd.BroadcastUint8s(tag)).AndNot(ctrl)
}

func v28AnyMatch(mask simd.Mask8s) bool { return mask.Any() }

func v28FirstMatch(mask simd.Mask8s) uintptr {
	return uintptr(mask.TrailingZeros())
}

// Clear the selected lane without packing the mask into a scalar bitset.
func v28NextMatch(mask simd.Mask8s, lane uintptr) simd.Mask8s {
	ids := simd.LoadUint8s(v28LaneIDs[:])
	return mask.AndNot(ids.Equal(simd.BroadcastUint8s(uint8(lane + 1))))
}

// v28MaskBits converts a Mask8s into V28's scalar lane bitmap. Go 1.28rc1 has
// no Mask8s.ToBits, so compress each group of eight 0x00/0xff lanes into one
// bit per lane, with lane 0 in bit 0.
func v28MaskBits(mask simd.Mask8s) uint64 {
	var words [v28MaxVectorBytes / 8]uint64
	mask.ToInt8s().ToBits().ReshapeToUint64s().Store(words[:])
	var bitmap uint64
	for i := range (simd.Uint64s{}).Len() {
		byteBits := ((words[i] & 0x8080808080808080) * 0x0002040810204081) >> 56
		bitmap |= byteBits << (i * 8)
	}
	return bitmap
}

func v28FullBits(words simd.Uint8s) uint64 {
	mask := words.Min(simd.BroadcastUint8s(v28TagDeleted)).Equal(words)
	return ^v28MaskBits(mask) & (uint64(1)<<(words.Len()-v28CtrlBytes) - 1)
}
