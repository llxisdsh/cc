//go:build !race && goexperiment.simdstable && go1.28

package cc

import (
	"math/bits"
	"simd"
	"unsafe"
)

func init() {
	v28InitSIMDLayout()
}

func v28InitSIMDLayout() {
	vectorBytes := uintptr(simd.Uint8s{}.Len())
	// Alignment requires a power of two; probing currently consumes one word.
	if vectorBytes < v28MinVectorBytes || vectorBytes > v28MaxVectorBytes ||
		vectorBytes&(vectorBytes-1) != 0 {
		panic("cc: unsupported V28 SIMD vector size")
	}
	v28VectorBytes = vectorBytes
	v28SlotsPerBucket = vectorBytes - v28CtrlBytes
	v28LaneMask = uint64(1)<<v28SlotsPerBucket - 1
}

// v28MaskBits converts the portable mask to one bit per byte lane. Go 1.28rc1
// does not yet expose Mask8s.ToBits, so use the portable mask/vector
// conversions that are available in that toolchain.
func v28MaskBits(mask simd.Mask8s) uint64 {
	var words [v28MaxVectorBytes / 8]uint64
	mask.ToInt8s().ToBits().ReshapeToUint64s().Store(words[:])

	var bitmap uint64
	for i := uintptr(0); i < v28VectorBytes/8; i++ {
		byteBits := ((words[i] & 0x8080808080808080) * 0x0002040810204081) >> 56
		bitmap |= byteBits << (i * 8)
	}
	return bitmap
}

func v28MatchBits(b v28Bucket, tag uint8) uint64 {
	words := simd.LoadUint8s(unsafe.Slice((*uint8)(b.ptr), simd.Uint8s{}.Len()))
	return v28MaskBits(words.Equal(simd.BroadcastUint8s(tag))) & v28LaneMask
}

func v28EmptyBits(b v28Bucket) uint64 {
	words := simd.LoadUint8s(unsafe.Slice((*uint8)(b.ptr), simd.Uint8s{}.Len()))
	return v28MaskBits(words.Equal(simd.BroadcastUint8s(v28TagEmpty))) & v28LaneMask
}

func v28DeletedBits(b v28Bucket) uint64 {
	words := simd.LoadUint8s(unsafe.Slice((*uint8)(b.ptr), simd.Uint8s{}.Len()))
	return v28MaskBits(words.Equal(simd.BroadcastUint8s(v28TagDeleted))) & v28LaneMask
}

// v28InsertLane prefers a deleted lane in the same bucket snapshot when the
// bucket also has an empty lane, so absence is still proven by that snapshot.
// Reusing deleted lanes from earlier buckets would need a cross-bucket proof
// under concurrent delete/insert races.
func v28InsertLane(b v28Bucket, empty uint64) (uintptr, bool) {
	if v28EnableTerminalTombstoneReuse {
		if deleted := v28DeletedBits(b); deleted != 0 {
			return uintptr(bits.TrailingZeros64(deleted)), true
		}
	}
	return uintptr(bits.TrailingZeros64(empty)), false
}

func v28FullBits(b v28Bucket) uint64 {
	words := simd.LoadUint8s(unsafe.Slice((*uint8)(b.ptr), simd.Uint8s{}.Len()))
	// Portable Uint8s has no Greater: x > 1 is equivalent to (x & 0xfe) != 0.
	return v28MaskBits(words.And(simd.BroadcastUint8s(0xfe)).NotEqual(simd.BroadcastUint8s(0))) & v28LaneMask
}
